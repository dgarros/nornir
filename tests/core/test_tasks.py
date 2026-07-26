import asyncio
import functools
import logging
import warnings
from typing import Any, Callable, List, Optional

import pytest

from nornir.core import Nornir
from nornir.core.exceptions import AsyncTaskOnSyncRunnerError, NornirSubTaskError
from nornir.core.inventory import Host
from nornir.core.processor import Processors
from nornir.core.task import MultiResult, Result, Task, is_async_task


class CustomException(Exception):
    pass


def a_task_for_testing(task: Task, fail_on: Optional[List[str]] = None) -> Result:
    fail_on = fail_on or []
    if task.host.name in fail_on:
        raise CustomException()
    return Result(host=task.host, stdout=task.host.name)


def a_failed_task_for_testing(task: Task) -> Result:
    return Result(host=task.host, stdout=task.host.name, failed=True)


def a_failed_task_for_testing_overrides_severity(task: Task) -> Result:
    return Result(
        host=task.host,
        stdout=task.host.name,
        failed=True,
        severity_level=logging.CRITICAL,
    )


def a_task_to_test_dry_run(
    task: Task, expected_dry_run_value: bool, dry_run: Optional[bool] = None
) -> None:
    assert task.is_dry_run(dry_run) is expected_dry_run_value


def sub_task_for_testing(task: Task, fail_on: Optional[List[str]] = None) -> None:
    task.run(
        a_task_for_testing,
        fail_on=fail_on,
    )


def sub_task_for_testing_overrides_severity(
    task: Task, fail_on: Optional[List[str]] = None
) -> None:
    task.run(
        a_task_for_testing,
        fail_on=fail_on,
        severity_level=logging.DEBUG,
    )


def fail_command_subtask_no_capture(task: Task, fail_on: Optional[List[str]] = None) -> str:
    task.run(a_task_for_testing, fail_on=fail_on)
    return "I shouldn't be here"


def fail_command_subtask_capture(task: Task, fail_on: Optional[List[str]] = None) -> Optional[str]:
    try:
        task.run(a_task_for_testing, fail_on=fail_on)
    except Exception:
        return "I captured this succcessfully"
    return None


async def an_async_task_for_testing(task: Task) -> Result:
    await asyncio.sleep(0)
    return Result(host=task.host, stdout=task.host.name)


class SyncCallableTask:
    def __call__(self, task: Task) -> Result:
        return Result(host=task.host, stdout=task.host.name)


class AsyncCallableTask:
    async def __call__(self, task: Task) -> Result:
        await asyncio.sleep(0)
        return Result(host=task.host, stdout=task.host.name)


async def an_async_failing_task(task: Task) -> Result:
    await asyncio.sleep(0)
    raise CustomException()


def a_grouped_task(task: Task) -> None:
    task.run(a_task_for_testing)
    task.run(a_task_for_testing, name="again")


async def an_async_grouped_task(task: Task) -> None:
    await task.arun(an_async_task_for_testing)
    await task.arun(an_async_task_for_testing, name="again")


async def an_async_grouped_task_that_fails(task: Task) -> None:
    await task.arun(an_async_failing_task)
    await task.arun(an_async_task_for_testing, name="never_runs")


def make_task(fn: Callable[..., Any], nornir: Nornir, **kwargs: Any) -> Task:
    """Build a bare Task the way Nornir.run does, so start/astart can be driven directly."""
    return Task(fn, nornir, global_dry_run=False, processors=Processors(), **kwargs)


def a_host(nornir: Nornir) -> Host:
    return nornir.inventory.hosts["dev1.group_1"]


class TestIsAsyncTask:
    def test_plain_function(self) -> None:
        assert not is_async_task(a_task_for_testing)

    def test_coroutine_function(self) -> None:
        assert is_async_task(an_async_task_for_testing)

    def test_partial_of_plain_function(self) -> None:
        assert not is_async_task(functools.partial(a_task_for_testing, fail_on=[]))

    def test_partial_of_coroutine_function(self) -> None:
        assert is_async_task(functools.partial(an_async_task_for_testing))

    def test_callable_with_sync_call(self) -> None:
        assert not is_async_task(SyncCallableTask())

    def test_callable_with_async_call(self) -> None:
        assert is_async_task(AsyncCallableTask())


class Test:
    def test_task(self, nornir: Nornir) -> None:
        result = nornir.run(a_task_for_testing)
        assert result
        for h, r in result.items():
            assert r.stdout.strip() == h

    def test_sub_task(self, nornir: Nornir) -> None:
        result = nornir.run(sub_task_for_testing)
        assert result
        for h, r in result.items():
            assert r[0].name == "sub_task_for_testing"
            assert r[1].name == "a_task_for_testing"
            assert r[1].stdout is not None
            assert h == r[1].stdout.strip()

    def test_skip_failed_host(self, nornir: Nornir) -> None:
        result = nornir.run(sub_task_for_testing, fail_on=["dev3.group_2"])
        assert result.failed
        assert "dev3.group_2" in result

        for h, r in result.items():
            if h == "dev3.group_2":
                assert r.failed
            else:
                assert not r.failed
                assert r[1].stdout is not None
                assert h == r[1].stdout.strip()

        result = nornir.run(a_task_for_testing)
        assert not result.failed
        assert "dev3.group_2" not in result

    def test_run_on(self, nornir: Nornir) -> None:
        result = nornir.run(a_task_for_testing, fail_on=["dev3.group_2"])
        assert result.failed
        assert "dev3.group_2" in result
        assert "dev1.group_1" in result

        result = nornir.run(a_task_for_testing, fail_on=["dev3.group_2"], on_failed=True)
        assert result.failed
        assert "dev3.group_2" in result
        assert "dev1.group_1" in result

        result = nornir.run(
            a_task_for_testing, fail_on=["dev3.group_2"], on_failed=True, on_good=False
        )
        assert result.failed
        assert "dev3.group_2" in result
        assert "dev1.group_1" not in result

        result = nornir.run(
            a_task_for_testing, fail_on=["dev3.group_2"], on_failed=False, on_good=True
        )
        assert not result.failed
        assert "dev3.group_2" not in result
        assert "dev1.group_1" in result

    def test_severity(self, nornir: Nornir) -> None:
        r = nornir.run(a_task_for_testing)
        for host, result in r.items():
            assert result[0].severity_level == logging.INFO

        r = nornir.run(a_task_for_testing, severity_level=logging.WARN)
        for host, result in r.items():
            assert result[0].severity_level == logging.WARN

        r = nornir.run(sub_task_for_testing, severity_level=logging.WARN)
        for host, result in r.items():
            for sr in result:
                assert sr.severity_level == logging.WARN

        r = nornir.run(
            sub_task_for_testing_overrides_severity,
            fail_on=["dev3.group_2"],
            severity_level=logging.WARN,
        )
        for host, result in r.items():
            if host == "dev3.group_2":
                assert result[0].severity_level == logging.ERROR
            else:
                assert result[0].severity_level == logging.WARN
                assert result[1].severity_level == logging.DEBUG

        r = nornir.run(a_failed_task_for_testing)
        for host, result in r.items():
            assert result[0].severity_level == logging.ERROR
        # Reset all failed host for next test
        nornir.data.reset_failed_hosts()

        r = nornir.run(a_failed_task_for_testing, severity_level=logging.WARN)
        for host, result in r.items():
            assert result[0].severity_level == logging.ERROR
        # Reset all failed host for next test
        nornir.data.reset_failed_hosts()

        r = nornir.run(a_failed_task_for_testing_overrides_severity)
        for host, result in r.items():
            assert result[0].severity_level == logging.CRITICAL
        # Reset all failed host for next test
        nornir.data.reset_failed_hosts()

    def test_dry_run(self, nornir: Nornir) -> None:
        host = nornir.filter(name="dev3.group_2")
        r = host.run(a_task_to_test_dry_run, expected_dry_run_value=True)
        assert not r["dev3.group_2"].failed

        r = host.run(a_task_to_test_dry_run, dry_run=False, expected_dry_run_value=False)
        assert not r["dev3.group_2"].failed

        nornir.data.dry_run = False
        r = host.run(a_task_to_test_dry_run, expected_dry_run_value=False)
        assert not r["dev3.group_2"].failed

        nornir.data.dry_run = True
        r = host.run(a_task_to_test_dry_run, expected_dry_run_value=False)
        assert r["dev3.group_2"].failed

    def test_subtask_exception_no_capture(self, nornir: Nornir) -> None:
        host = nornir.filter(name="dev1.group_1")
        r = host.run(task=fail_command_subtask_no_capture, fail_on=["dev1.group_1"])
        assert r.failed
        assert r["dev1.group_1"][0].exception.__class__ is NornirSubTaskError
        assert r["dev1.group_1"][1].exception.__class__ is CustomException

    def test_subtask_exception_capture(self, nornir: Nornir) -> None:
        host = nornir.filter(name="dev1.group_1")
        r = host.run(task=fail_command_subtask_capture, fail_on=["dev1.group_1"])
        assert r.failed
        assert not r["dev1.group_1"][0].exception
        assert r["dev1.group_1"][0].result == "I captured this succcessfully"
        assert r["dev1.group_1"][1].exception.__class__ is CustomException


class TestAstart:
    """astart must be indistinguishable from start apart from the await."""

    @pytest.mark.asyncio
    async def test_astart_matches_start(self, nornir: Nornir) -> None:
        host = a_host(nornir)
        sync = make_task(a_task_for_testing, nornir).start(host)
        r = await make_task(an_async_task_for_testing, nornir).astart(host)

        assert type(r) is type(sync) is MultiResult
        assert len(r) == len(sync) == 1
        assert r.failed == sync.failed is False
        assert r[0].name == "an_async_task_for_testing"
        assert sync[0].name == "a_task_for_testing"
        assert r[0].severity_level == sync[0].severity_level == logging.INFO
        assert r[0].stdout == sync[0].stdout == host.name

    @pytest.mark.asyncio
    async def test_astart_inherits_severity_level(self, nornir: Nornir) -> None:
        host = a_host(nornir)
        task = make_task(an_async_task_for_testing, nornir, severity_level=logging.WARN)
        r = await task.astart(host)
        assert r[0].severity_level == logging.WARN

    @pytest.mark.asyncio
    async def test_astart_failure_is_captured_not_propagated(self, nornir: Nornir) -> None:
        host = a_host(nornir)
        sync = make_task(a_task_for_testing, nornir, fail_on=[host.name]).start(host)
        r = await make_task(an_async_failing_task, nornir).astart(host)

        assert r.failed == sync.failed is True
        assert r[0].exception.__class__ is sync[0].exception.__class__ is CustomException
        assert r[0].severity_level == sync[0].severity_level == logging.ERROR


class TestArun:
    """arun must append subtasks and short-circuit exactly as run does."""

    @pytest.mark.asyncio
    async def test_arun_appends_like_run(self, nornir: Nornir) -> None:
        host = a_host(nornir)
        sync = make_task(a_grouped_task, nornir).start(host)
        r = await make_task(an_async_grouped_task, nornir).astart(host)

        assert len(r) == len(sync) == 3
        # own result first, subtasks in call order
        assert [sub.name for sub in r] == [
            "an_async_grouped_task",
            "an_async_task_for_testing",
            "again",
        ]
        assert [sub.name for sub in sync] == [
            "a_grouped_task",
            "a_task_for_testing",
            "again",
        ]
        assert r.failed == sync.failed is False

    @pytest.mark.asyncio
    async def test_arun_failing_subtask_short_circuits(self, nornir: Nornir) -> None:
        host = a_host(nornir)
        r = await make_task(an_async_grouped_task_that_fails, nornir).astart(host)

        assert r.failed
        # the second subtask never ran
        assert len(r) == 2
        assert r[0].exception.__class__ is NornirSubTaskError
        assert r[1].exception.__class__ is CustomException

    @pytest.mark.asyncio
    async def test_arun_raises_nornir_subtask_error(self, nornir: Nornir) -> None:
        parent = make_task(an_async_grouped_task, nornir)
        parent.host = a_host(nornir)
        with pytest.raises(NornirSubTaskError):
            await parent.arun(an_async_failing_task)


class TestAsyncTaskOnSyncRunner:
    """FR-009: Task.start must reject an 'async def' task instead of silently mis-handling it."""

    def test_raises_and_emits_no_never_awaited_warning(self, nornir: Nornir) -> None:
        # The nornir fixture is configured with a synchronous runner, so this drives
        # Task.start with a coroutine function — what used to produce
        # Result(result=<coroutine object>) plus a bare RuntimeWarning.
        #
        # NB: warnings.catch_warnings(record=True), not pytest.warns(None), which is
        # deprecated since pytest 7 and an error in pytest 8.
        with warnings.catch_warnings(record=True) as caught:
            warnings.simplefilter("always")
            with pytest.raises(AsyncTaskOnSyncRunnerError, match="AsyncRunner") as e:
                nornir.run(an_async_task_for_testing)

        assert "an_async_task_for_testing" in str(e.value)
        assert not [w for w in caught if "never awaited" in str(w.message)]

    def test_callable_object_with_async_call_is_rejected_too(self, nornir: Nornir) -> None:
        with pytest.raises(AsyncTaskOnSyncRunnerError):
            make_task(AsyncCallableTask(), nornir, name="async_callable").start(a_host(nornir))

    def test_sync_task_returning_a_plain_value_is_unaffected(self, nornir: Nornir) -> None:
        r = make_task(a_task_for_testing, nornir).start(a_host(nornir))

        assert not r.failed
        assert r[0].stdout == a_host(nornir).name
