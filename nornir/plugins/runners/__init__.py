import asyncio
import logging
from concurrent.futures import ThreadPoolExecutor
from typing import List

from nornir.core.exceptions import RunnerInEventLoopError, SyncTaskOnAsyncRunnerError
from nornir.core.inventory import Host
from nornir.core.task import AggregatedResult, MultiResult, Task, is_async_task

logger = logging.getLogger(__name__)


class SerialRunner:
    """
    SerialRunner runs the task over each host one after the other without any parellelization
    """

    def __init__(self) -> None:
        pass

    def run(self, task: Task, hosts: List[Host]) -> AggregatedResult:
        result = AggregatedResult(task.name)
        for host in hosts:
            result[host.name] = task.copy().start(host)
        return result


class ThreadedRunner:
    """
    ThreadedRunner runs the task over each host using threads

    Arguments:
        num_workers: number of threads to use
    """

    def __init__(self, num_workers: int = 20) -> None:
        self.num_workers = num_workers

    def run(self, task: Task, hosts: List[Host]) -> AggregatedResult:
        result = AggregatedResult(task.name)
        futures = []
        with ThreadPoolExecutor(self.num_workers) as pool:
            for host in hosts:
                future = pool.submit(task.copy().start, host)
                futures.append(future)

        for future in futures:
            worker_result = future.result()
            result[worker_result.host.name] = worker_result
        return result


class AsyncRunner:
    """
    AsyncRunner runs an ``async def`` task over each host using asyncio, with concurrency
    bounded by a semaphore. No per-host OS thread is created.

    Arguments:
        num_workers: maximum number of hosts executing concurrently. Defaults to 20, the same
            as ``ThreadedRunner``, so a threaded config ported over keeps its fan-out. The cap
            protects the *devices*, not the client: coroutines are cheap, but a few thousand
            simultaneous sessions is a denial of service against the gear. Fanning out to
            thousands is supported and has to be asked for explicitly.
    """

    def __init__(self, num_workers: int = 20) -> None:
        self.num_workers = num_workers

    def run(self, task: Task, hosts: List[Host]) -> AggregatedResult:
        try:
            asyncio.get_running_loop()
        except RuntimeError:
            pass  # no loop in this thread, so we are free to own one
        else:
            # We drive our own loop and refuse to nest, patch or replace the caller's one
            raise RunnerInEventLoopError(self)

        return asyncio.run(self._arun_and_close(task, hosts))

    async def _arun_and_close(self, task: Task, hosts: List[Host]) -> AggregatedResult:
        """
        :meth:`arun` plus the connection cleanup that only the loop-owning entrypoint can do.

        Deliberately *not* folded into :meth:`arun`: under ``Nornir.arun`` the caller owns the
        loop, it outlives the call, and reusing a connection across calls is the supported
        pattern there (FR-015, research.md D11).
        """
        try:
            return await self.arun(task, hosts)
        finally:
            # In a `finally` because a run that raised still has to give its connections back
            # before the loop dies — a leak is a leak either way.
            await self._aclose_async_connections(hosts)

    async def _aclose_async_connections(self, hosts: List[Host]) -> None:
        """
        Close the async connections opened under *this* loop, before ``asyncio.run`` tears it
        down. ``host.connections`` outlives the loop, so a cached transport bound to a closed
        loop would make the next ``run()`` fail with an opaque cross-loop error (research.md
        D11).

        Only connections carrying a record of the running loop are closed. Sync connections have
        no loop affinity and never get a record, so their cross-run caching — long-standing
        documented behaviour, see ``docs/howto/handling_connections.ipynb`` — keeps working
        untouched. A record naming some *other* loop belongs to a caller-owned ``arun()`` loop
        and is not ours to close either.
        """
        loop = asyncio.get_running_loop()
        for host in hosts:
            # Materialised because aclose_connection mutates _connection_loops as it goes.
            opened_here = [n for n, ref in host._connection_loops.items() if ref() is loop]
            for name in opened_here:
                try:
                    await host.aclose_connection(name)
                except Exception:
                    # Isolated per connection: this runs in a `finally`, so a raise here would
                    # abandon every host still to be closed *and* replace the run's own result
                    # or exception with a cleanup failure. Nothing about a close going wrong
                    # outranks what the run itself came back with.
                    logger.exception("Host %r: failed to close connection %r", host.name, name)

    async def arun(self, task: Task, hosts: List[Host]) -> AggregatedResult:
        # Validated once, here, rather than per host: a sync task cannot be awaited by any
        # host, so fanning out first would only turn one clear mistake into N identical
        # per-host failures after the work of setting them up. Checked before the semaphore
        # and the gather so nothing runs at all.
        if not is_async_task(task.task):
            raise SyncTaskOnAsyncRunnerError(task.task, self)

        # The cap is otherwise invisible: a slow 5000-host run looks the same whether
        # num_workers is 20 or 500, so log the effective value.
        logger.debug(
            "AsyncRunner: running %d hosts with num_workers=%d", len(hosts), self.num_workers
        )

        # Built here rather than in __init__ on purpose: a semaphore binds to the loop that
        # is running when it is created, so one built in __init__ would be tied to a dead
        # loop on the second run. Building it per run also keeps the runner reusable.
        sem = asyncio.Semaphore(self.num_workers)

        async def run_host(host: Host) -> MultiResult:
            async with sem:
                return await task.copy().astart(host)

        # Explicit tasks, not bare coroutines, because gather does NOT cancel siblings when one
        # child raises — they keep running with nobody left to collect them, and the caller's
        # `finally` would close their connections mid-flight. astart already turns every
        # per-host Exception into a failed Result, so getting here at all means something
        # escaped it (a raising processor, a BaseException), and the run is over either way.
        # asyncio.TaskGroup does exactly this, but it is 3.11+ and 3.10 is supported.
        tasks = [asyncio.ensure_future(run_host(host)) for host in hosts]
        try:
            host_results = await asyncio.gather(*tasks)
        except BaseException:
            # Also the path taken when the caller cancels the outer `await arun(...)`: gather
            # cancels the children on its own there, and awaiting them out is what makes the
            # cancellation actually settle before it propagates.
            for pending in tasks:
                pending.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)
            raise

        result = AggregatedResult(task.name)
        # gather preserves input order, so hosts and results line up positionally
        for host, host_result in zip(hosts, host_results, strict=True):
            result[host.name] = host_result
        return result
