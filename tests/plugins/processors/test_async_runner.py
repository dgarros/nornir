import asyncio

import pytest

from nornir.core import Nornir
from nornir.core.exceptions import NornirExecutionError
from nornir.core.task import Result, Task
from nornir.plugins.runners import AsyncRunner, ThreadedRunner

NUM_WORKERS = 20
FAILING_HOST = "dev3.group_2"


class CustomException(Exception):
    pass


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


class Test:
    def test_async_run_matches_threaded_run(self, nornir: Nornir) -> None:
        """SC-002: the async run is shape-identical to the threaded run of the sync twin."""
        a = nornir.with_runner(AsyncRunner(num_workers=NUM_WORKERS)).run(an_async_task)
        s = nornir.with_runner(ThreadedRunner(num_workers=NUM_WORKERS)).run(a_sync_twin)

        assert sorted(a) == sorted(s) == sorted(nornir.inventory.hosts)
        assert {k: len(v) for k, v in a.items()} == {k: len(v) for k, v in s.items()}
        assert {k: v.failed for k, v in a.items()} == {k: v.failed for k, v in s.items()}
        assert a.failed == s.failed is False
        assert {k: v[0].result for k, v in a.items()} == {k: v[0].result for k, v in s.items()}

    def test_failure_is_isolated_to_one_host(self, nornir: Nornir) -> None:
        result = nornir.with_runner(AsyncRunner(num_workers=NUM_WORKERS)).run(
            an_async_task_failing_on_one_host,
        )

        assert sorted(result) == sorted(nornir.inventory.hosts)
        assert result.failed
        assert list(result.failed_hosts) == [FAILING_HOST]
        assert isinstance(result[FAILING_HOST][0].exception, CustomException)
        for name, host_result in result.items():
            if name != FAILING_HOST:
                assert not host_result.failed
                assert host_result[0].result == name

    def test_raise_on_error_false(self, nornir: Nornir) -> None:
        result = nornir.with_runner(AsyncRunner(num_workers=NUM_WORKERS)).run(
            an_async_task_failing_on_one_host, raise_on_error=False
        )
        assert result.failed
        assert nornir.data.failed_hosts == {FAILING_HOST}

    def test_raise_on_error_true(self, nornir: Nornir) -> None:
        with pytest.raises(NornirExecutionError) as e:
            nornir.with_runner(AsyncRunner(num_workers=NUM_WORKERS)).run(
                an_async_task_failing_on_one_host, raise_on_error=True
            )
        assert list(e.value.failed_hosts) == [FAILING_HOST]
        assert isinstance(e.value.result[FAILING_HOST][0].exception, CustomException)
