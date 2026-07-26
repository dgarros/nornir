import asyncio
import os
import threading
from typing import Any, Dict

import pytest

from nornir import InitNornir
from nornir.core import Nornir
from nornir.core.exceptions import (
    NornirExecutionError,
    RunnerInEventLoopError,
    SyncTaskOnAsyncRunnerError,
)
from nornir.core.inventory import Host, Hosts, Inventory
from nornir.core.task import AggregatedResult, Result, Task
from nornir.plugins.runners import AsyncRunner, ThreadedRunner

NUM_WORKERS = 20
FAILING_HOST = "dev3.group_2"
# Big enough that "one thread per host" and "no thread per host" are far apart.
MANY_HOSTS = 200
INVENTORY_DATA = os.path.join(
    os.path.dirname(os.path.dirname(os.path.dirname(os.path.realpath(__file__)))),
    "inventory_data",
)


def a_nornir_with_many_hosts() -> Nornir:
    """A Nornir whose only interesting property is having far more hosts than workers."""
    hosts = Hosts({f"h{i}": Host(name=f"h{i}") for i in range(MANY_HOSTS)})
    return Nornir(inventory=Inventory(hosts=hosts))


def an_init_nornir(runner: Dict[str, Any]) -> Nornir:
    """A fully configuration-driven Nornir, with the runner selected by plugin name."""
    return InitNornir(
        inventory={
            "plugin": "SimpleInventory",
            "options": {
                "host_file": os.path.join(INVENTORY_DATA, "hosts.yaml"),
                "group_file": os.path.join(INVENTORY_DATA, "groups.yaml"),
                "defaults_file": os.path.join(INVENTORY_DATA, "defaults.yaml"),
            },
        },
        runner=runner,
    )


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

    def test_concurrency_is_bounded_by_num_workers(self, nornir: Nornir) -> None:
        """SC-005: never more than num_workers hosts in flight, and every host still runs.

        Run twice through *one* runner instance: a semaphore built in ``__init__`` instead of
        per run binds to the first run's loop, and run() closes that loop when it returns. So
        the second run is what makes "built per run" an invariant rather than a comment.
        """
        in_flight = peak = 0

        async def counted(task: Task) -> Result:
            nonlocal in_flight, peak
            # No lock needed: single-threaded event loop, and no await between the
            # increment and the peak read, so this block cannot be interleaved.
            in_flight += 1
            peak = max(peak, in_flight)
            await asyncio.sleep(0)
            in_flight -= 1
            return Result(host=task.host, result=task.host.name)

        num_hosts = len(nornir.inventory.hosts)
        assert num_hosts > 2, "the bound is only meaningful with more hosts than workers"

        runner = AsyncRunner(num_workers=2)
        for _ in range(2):
            in_flight = peak = 0

            result = nornir.with_runner(runner).run(counted)

            # Upper bound is the contract; the lower bound proves the cap is not serialising.
            assert 1 < peak <= 2
            assert in_flight == 0
            assert sorted(result) == sorted(nornir.inventory.hosts)

    def test_default_num_workers_matches_threaded_runner(self) -> None:
        """FR-008: the async default is the threaded default."""
        assert AsyncRunner().num_workers == ThreadedRunner().num_workers == 20

    def test_no_thread_is_created_per_host(self) -> None:
        """SC-006: thread count does not grow with the number of hosts."""
        nr = a_nornir_with_many_hosts()
        before = threading.active_count()

        result = nr.with_runner(AsyncRunner()).run(an_async_task)

        # A per-host thread would show up as growth of ~MANY_HOSTS. The assertion is
        # "not proportional to host count", not "exactly equal", because unrelated
        # machinery (asyncio's default executor, pytest plugins) may add a few.
        assert threading.active_count() - before < MANY_HOSTS // 10
        assert len(result) == MANY_HOSTS

    def test_selected_from_configuration(self) -> None:
        """FR-012: plugin name plus options is all it takes — no configuration code changed."""
        nr = an_init_nornir({"plugin": "async", "options": {"num_workers": 100}})

        assert isinstance(nr.runner, AsyncRunner)
        assert nr.runner.num_workers == 100

    def test_matched_worker_counts_are_structurally_equivalent(self) -> None:
        """SC-009: at equal concurrency the async run matches the threaded one, without threads.

        Structural assertions only — wall-clock comparisons between the two runners are
        inherently flaky and prove nothing about the concurrency model.
        """
        nr = a_nornir_with_many_hosts()

        before = threading.active_count()
        a = nr.with_runner(AsyncRunner(num_workers=NUM_WORKERS)).run(an_async_task)
        async_thread_growth = threading.active_count() - before

        s = nr.with_runner(ThreadedRunner(num_workers=NUM_WORKERS)).run(a_sync_twin)

        assert sorted(a) == sorted(s) == sorted(nr.inventory.hosts)
        assert {k: v[0].result for k, v in a.items()} == {k: v[0].result for k, v in s.items()}
        assert a.failed == s.failed is False
        assert async_thread_growth < MANY_HOSTS // 10


class TestCoexistence:
    """US4: both runners usable from the same Nornir object, feeding the same downstream code."""

    def test_both_runners_from_one_nornir_object(self, nornir: Nornir) -> None:
        def summarise(result: AggregatedResult) -> Dict[str, Any]:
            """Stands in for any downstream code that consumes an AggregatedResult."""
            return {name: (len(r), r.failed, r[0].result) for name, r in result.items()}

        threaded = nornir.with_runner(ThreadedRunner(num_workers=NUM_WORKERS)).run(a_sync_twin)
        asynced = nornir.with_runner(AsyncRunner(num_workers=NUM_WORKERS)).run(an_async_task)

        assert type(threaded) is type(asynced) is AggregatedResult
        assert threaded.failed == asynced.failed is False
        # The point of the test: one consumer, two runners, indistinguishable output.
        assert summarise(threaded) == summarise(asynced)
        # Neither with_runner() call mutated the shared object they were both derived from.
        assert not isinstance(nornir.runner, (ThreadedRunner, AsyncRunner))


class TestColourMismatch:
    """FR-009: a task and its runner must agree on colour, and say so usefully when they don't."""

    def test_sync_task_on_async_runner_raises_before_any_host_runs(self, nornir: Nornir) -> None:
        hosts_run = 0

        def a_sync_task_counting_hosts(task: Task) -> Result:
            nonlocal hosts_run
            hosts_run += 1
            return Result(host=task.host, result=task.host.name)

        with pytest.raises(SyncTaskOnAsyncRunnerError) as e:
            nornir.with_runner(AsyncRunner()).run(a_sync_task_counting_hosts)

        assert "a_sync_task_counting_hosts" in str(e.value)
        assert "async def" in str(e.value)
        # The substance of the check: validated up front, so no host did any work at all.
        # Without this assertion the test cannot tell one clear error from N identical ones.
        assert hosts_run == 0

    @pytest.mark.asyncio
    async def test_run_from_inside_a_running_loop_raises(self, nornir: Nornir) -> None:
        """The loop-owning entrypoint must refuse to nest, and leave the caller's loop alone."""
        with pytest.raises(RunnerInEventLoopError, match="arun"):
            nornir.with_runner(AsyncRunner()).run(an_async_task)

        # No patching, no nesting, no replacement: the caller's loop still works afterwards.
        await asyncio.sleep(0)
        assert asyncio.get_running_loop().is_running()


class TestContextManager:
    """SC-010/FR-016: Nornir's own housekeeping must not trip the FR-009 colour check."""

    def test_context_manager_does_not_raise_under_async_runner(self) -> None:
        with an_init_nornir({"plugin": "async"}) as nr:
            nr.run(an_async_task)
        # __exit__ -> close_connections() must not raise

    def test_close_connections_called_directly_under_async_runner(self) -> None:
        nr = an_init_nornir({"plugin": "async"})
        nr.run(an_async_task)

        nr.close_connections()

        assert all(host.connections == {} for host in nr.inventory.hosts.values())

    def test_context_manager_unchanged_under_sync_runner(self) -> None:
        with an_init_nornir({"plugin": "threaded"}) as nr:
            nr.run(a_sync_twin)

        assert all(host.connections == {} for host in nr.inventory.hosts.values())
