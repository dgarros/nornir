"""
US2: the same task library, awaited from inside the caller's own event loop.

The contract, its models and the sync implementations come from ``test_task_library`` by import
rather than being redefined here. SC-002's claim is that **one** contract serves both entry points,
and a private copy of it in this module would quietly stop testing that.

Anything awaiting ``arun_task`` needs a live loop and so carries ``@pytest.mark.asyncio``
(``asyncio_mode = "strict"``). The two cases that need a loop of their *own* — a second
``asyncio.run`` for the cross-loop connection error, and ``AsyncRunner.run``'s refusal to nest —
stay plain ``def`` tests.
"""

import asyncio
import gc
import threading
from typing import Any, Dict, List, Optional

import pytest

from nornir.core import Nornir
from nornir.core.exceptions import (
    AsyncTaskOnSyncRunnerError,
    ConnectionLoopMismatchError,
    ConnectionNotAsync,
    ImplementationColourMismatch,
    NoImplementationRegistered,
    RunnerNotAsyncError,
    SyncTaskOnAsyncRunnerError,
)
from nornir.core.inventory import Defaults, Groups, Host, Hosts, Inventory
from nornir.core.plugins.connections import ConnectionPluginRegister
from nornir.core.state import GlobalState
from nornir.core.task import AggregatedResult, Task
from nornir.core.tasks import implements
from nornir.plugins.runners import AsyncRunner, ThreadedRunner
from tests.core.test_connections import AsyncDummyConnectionPlugin, DummyConnectionPlugin
from tests.core.test_task_library import (
    COVERED,
    GET_CONFIG,
    MIXED_FLEET,
    UNCOVERED,
    GetConfigInput,
    GetConfigOutput,
    async_get_config,
    register_all,
    sync_eos_get_config,
    sync_get_config,
)

# Big enough that "one thread per host" and "no thread per host" are far apart.
MANY_HOSTS = 200


@implements(GET_CONFIG, platform="ios", connection="dummy")
async def async_ios_get_config(task: Task, params: GetConfigInput) -> GetConfigOutput:
    await asyncio.sleep(0)  # stands in for the await a real implementation does on the wire
    return GetConfigOutput(config=f"{task.host.name}:{params.target}")


@implements(GET_CONFIG, platform="ios", connection="sync_dummy")
async def aget_config_over_a_sync_connection(task: Task, params: GetConfigInput) -> GetConfigOutput:
    """FR-016: an async implementation asks for its transport through the *async* accessor."""
    conn = await task.host.aget_connection("sync_dummy", task.nornir.config)
    return GetConfigOutput(config=str(conn))


@implements(GET_CONFIG, platform="ios", connection="async_dummy")
async def aget_config_over_an_async_connection(
    task: Task, params: GetConfigInput
) -> GetConfigOutput:
    conn = await task.host.aget_connection("async_dummy", task.nornir.config)
    return GetConfigOutput(config=str(conn))


def a_fleet(platforms: Dict[str, Optional[str]]) -> Inventory:
    """An inventory of one host per entry, with nothing on it but a name and a platform."""
    defaults = Defaults()
    return Inventory(
        hosts=Hosts(
            {
                name: Host(name=name, platform=platform, defaults=defaults)
                for name, platform in platforms.items()
            }
        ),
        groups=Groups(),
        defaults=defaults,
    )


@pytest.fixture
def nr() -> Nornir:
    """
    The same three-host mixed fleet the sync tests use, behind a real ``AsyncRunner``.

    One platform per host, because these tests are about which implementation — and which
    *colour* — each platform resolves to.
    """
    return Nornir(
        inventory=a_fleet(dict(MIXED_FLEET)),
        runner=AsyncRunner(num_workers=len(MIXED_FLEET)),
        data=GlobalState(),
    )


def shape(result: AggregatedResult) -> Dict[str, Any]:
    """The parts of an AggregatedResult that must not differ between the two entry points."""
    return {
        "type": type(result),
        "name": result.name,
        "failed": result.failed,
        "failed_hosts": sorted(result.failed_hosts),
        # On a failure Result.result holds the formatted traceback, which necessarily differs
        # between Task.start and Task.astart frames — compare the exception type there instead,
        # and the payload only on success.
        "hosts": {
            name: (len(r), r.failed, type(r[0].exception), None if r.failed else r[0].result)
            for name, r in result.items()
        },
    }


class TestArunTask:
    """T024 / US2 acceptance 1-3 / SC-004 / SC-005."""

    @pytest.mark.asyncio
    async def test_a_mixed_fleet_gets_the_same_shape_and_typed_payloads(self, nr: Nornir) -> None:
        register_all(async_ios_get_config, async_get_config)

        results = await nr.arun_task(
            GET_CONFIG, GetConfigInput(target="startup"), connection="dummy"
        )

        assert isinstance(results, AggregatedResult)
        # Named after the contract, exactly as run_task names it — SC-002 rests on this.
        assert results.name == "get_config"
        # Nothing is omitted: the uncovered host is in here too, failed.
        assert set(results) == set(MIXED_FLEET)

        for host in COVERED:
            payload = results[host][0].result
            assert isinstance(payload, GetConfigOutput)
            assert payload.config == f"{host}:startup"
            assert not results[host].failed

        assert results.failed
        assert list(results.failed_hosts) == [UNCOVERED]
        assert isinstance(results[UNCOVERED][0].exception, NoImplementationRegistered)

    @pytest.mark.asyncio
    async def test_a_sync_only_host_is_a_colour_mismatch_and_fails_alone(
        self, nr: Nornir, recwarn: pytest.WarningsRecorder
    ) -> None:
        register_all(sync_get_config, async_get_config)  # ios sync-only, eos async

        results = await nr.arun_task(GET_CONFIG, GetConfigInput(), connection="dummy")

        # Asserted by class, never by message text (SC-005) — and the same triple in the other
        # colour is a *different* gap from nothing being registered at all.
        assert isinstance(results["rtr-ios-1"][0].exception, ImplementationColourMismatch)
        assert not isinstance(results[UNCOVERED][0].exception, ImplementationColourMismatch)
        assert isinstance(results[UNCOVERED][0].exception, NoImplementationRegistered)

        # Only that host: eos had an async implementation and completed normally.
        assert not results["rtr-eos-1"].failed
        assert isinstance(results["rtr-eos-1"][0].result, GetConfigOutput)
        assert set(results.failed_hosts) == {"rtr-ios-1", UNCOVERED}

        # No coroutine was created and abandoned — resolution raises *before* anything is called.
        # Collected explicitly because the "never awaited" RuntimeWarning fires at finalisation,
        # which would otherwise land in some unrelated test later in the session.
        gc.collect()
        runtime = [str(w.message) for w in recwarn.list if issubclass(w.category, RuntimeWarning)]
        assert runtime == []

    @pytest.mark.asyncio
    async def test_the_colour_mismatch_message_names_both_corrective_actions(
        self, nr: Nornir
    ) -> None:
        """SC-005's other half: the class is what tests assert on, the text is what users read."""
        register_all(sync_get_config)

        results = await nr.arun_task(GET_CONFIG, GetConfigInput(), connection="dummy")
        failure = results["rtr-ios-1"][0].exception
        assert isinstance(failure, ImplementationColourMismatch)
        message = str(failure)

        assert failure.available_colour == "sync"
        assert failure.needed_colour == "async"
        for expected in (
            "'rtr-ios-1'",  # host
            "'get_config'",  # task
            "'ios'",  # platform
            "'dummy'",  # connection
            "sync colour only",  # the colour that *is* available
            "requires the async colour",  # the colour needed
            "'nr.run_task(...)'",  # corrective action 1: the other entry point
            "install an implementation",  # corrective action 2: the needed colour
        ):
            assert expected in message

    @pytest.mark.asyncio
    async def test_a_sync_only_runner_is_rejected_before_any_host_runs(self, nr: Nornir) -> None:
        called: List[str] = []

        @implements(GET_CONFIG, platform="ios", connection="dummy")
        async def counting_get_config(task: Task, params: GetConfigInput) -> GetConfigOutput:
            await asyncio.sleep(0)
            called.append(task.host.name)  # pragma: no cover - must never be reached
            return GetConfigOutput(config="")

        register_all(counting_get_config)

        with pytest.raises(RunnerNotAsyncError, match="AsyncRunner") as e:
            await nr.with_runner(ThreadedRunner()).arun_task(
                GET_CONFIG, GetConfigInput(), connection="dummy"
            )

        # Not an AttributeError on '.arun', and the message names the runner actually configured.
        assert "ThreadedRunner" in str(e.value)
        assert called == []

    @pytest.mark.asyncio
    @pytest.mark.parametrize("value", ["fail-run", "FAIL_RUN", "", "skipp"])
    async def test_an_unrecognised_on_missing_never_falls_through_to_skip(
        self, nr: Nornir, value: str
    ) -> None:
        register_all(async_ios_get_config)

        with pytest.raises(ValueError, match=r"skip.*fail_run"):
            await nr.arun_task(GET_CONFIG, GetConfigInput(), connection="dummy", on_missing=value)

    @pytest.mark.asyncio
    async def test_fail_run_is_gated_rather_than_silently_permissive(self, nr: Nornir) -> None:
        """The async path holds the same seam the sync one does: T030 owns the preflight pass."""
        register_all(async_ios_get_config)

        with pytest.raises(NotImplementedError):
            await nr.arun_task(
                GET_CONFIG, GetConfigInput(), connection="dummy", on_missing="fail_run"
            )


class TestTheLoopStaysTheCallersOwn:
    """T025 / SC-008 / SC-009."""

    @pytest.mark.asyncio
    async def test_a_heartbeat_keeps_ticking_while_arun_task_is_in_flight(self, nr: Nornir) -> None:
        ticks = 0

        async def heartbeat() -> None:
            nonlocal ticks
            while True:
                await asyncio.sleep(0.01)
                ticks += 1

        @implements(GET_CONFIG, platform="ios", connection="dummy")
        async def slow_enough_to_tick(task: Task, params: GetConfigInput) -> GetConfigOutput:
            await asyncio.sleep(0.05)
            return GetConfigOutput(config=task.host.name)

        register_all(slow_enough_to_tick)

        hb = asyncio.create_task(heartbeat())
        try:
            results = await nr.arun_task(GET_CONFIG, GetConfigInput(), connection="dummy")
        finally:
            hb.cancel()

        assert isinstance(results["rtr-ios-1"][0].result, GetConfigOutput)
        # Tick *count*, never a wall-clock duration: the claim is that the loop was never
        # monopolised, and elapsed-time assertions flake on loaded CI.
        assert ticks > 1, "event loop was blocked"

    @pytest.mark.asyncio
    async def test_no_thread_is_created_per_host(self) -> None:
        register_all(async_ios_get_config)
        nr = Nornir(
            inventory=a_fleet({f"h{i}": "ios" for i in range(MANY_HOSTS)}),
            runner=AsyncRunner(),
            data=GlobalState(),
        )
        before = threading.active_count()

        results = await nr.arun_task(GET_CONFIG, GetConfigInput(), connection="dummy")

        assert len(results) == MANY_HOSTS
        assert not results.failed
        # A per-host thread would show up as growth of ~MANY_HOSTS. "Not proportional to host
        # count", not "exactly equal", because unrelated machinery may add a few.
        assert threading.active_count() - before < MANY_HOSTS // 10


class TestEquivalence:
    """T026 / SC-002: one contract, one inventory, both entry points."""

    @pytest.mark.asyncio
    async def test_both_entry_points_produce_equivalent_results(self) -> None:
        register_all(sync_get_config, sync_eos_get_config, async_ios_get_config, async_get_config)
        inventory = a_fleet(dict(MIXED_FLEET))
        params = GetConfigInput(target="startup")
        threaded = Nornir(inventory=inventory, runner=ThreadedRunner(), data=GlobalState())
        asynced = Nornir(inventory=inventory, runner=AsyncRunner(), data=GlobalState())

        # The only difference between these two lines is the entry point. No branch on colour,
        # no second contract, no second set of arguments, no second inventory.
        synchronous = threaded.run_task(GET_CONFIG, params, connection="dummy")
        asynchronous = await asynced.arun_task(GET_CONFIG, params, connection="dummy")

        assert shape(synchronous) == shape(asynchronous)
        # Guard against the assertion above passing because both runs failed everywhere.
        assert set(synchronous.failed_hosts) == {UNCOVERED}
        assert isinstance(synchronous["rtr-ios-1"][0].result, GetConfigOutput)


class TestConnectionErrorsPassThrough:
    """T027 / FR-016 / FR-017 / US2 acceptance 6."""

    def setup_method(self) -> None:
        ConnectionPluginRegister.deregister_all()
        # `sync_dummy` implements only open/close; `async_dummy` only aopen/aclose.
        ConnectionPluginRegister.register("sync_dummy", DummyConnectionPlugin)
        ConnectionPluginRegister.register("async_dummy", AsyncDummyConnectionPlugin)

    def teardown_method(self) -> None:
        ConnectionPluginRegister.deregister_all()
        ConnectionPluginRegister.auto_register()

    @pytest.mark.asyncio
    async def test_a_cached_sync_connection_surfaces_connection_not_async(self, nr: Nornir) -> None:
        register_all(aget_config_over_a_sync_connection)
        one = nr.filter(name="rtr-ios-1")
        host = one.inventory.hosts["rtr-ios-1"]
        host.get_connection("sync_dummy", one.config)  # the name is already open, and it is sync

        results = await one.arun_task(GET_CONFIG, GetConfigInput(), connection="sync_dummy")

        failure = results["rtr-ios-1"][0]
        assert isinstance(failure.exception, ConnectionNotAsync)
        # Byte-for-byte the connection layer's own message: the dispatcher neither rewrites it
        # nor swallows it, it only lets Task.astart turn it into this host's failed Result.
        assert str(failure.exception) == str(ConnectionNotAsync("sync_dummy"))

    def test_a_cross_loop_async_connection_surfaces_the_loop_mismatch(self, nr: Nornir) -> None:
        """
        A plain sync test on purpose: it needs two distinct event loops, and a pytest-asyncio
        test only ever has one. Each ``asyncio.run`` below owns a loop of its own, which is
        exactly the situation a cached async connection cannot be reused across.
        """
        register_all(aget_config_over_an_async_connection)
        one = nr.filter(name="rtr-ios-1")
        host = one.inventory.hosts["rtr-ios-1"]
        asyncio.run(host.aopen_connection("async_dummy", one.config))

        results = asyncio.run(one.arun_task(GET_CONFIG, GetConfigInput(), connection="async_dummy"))

        failure = results["rtr-ios-1"][0]
        assert isinstance(failure.exception, ConnectionLoopMismatchError)
        assert str(failure.exception) == str(
            ConnectionLoopMismatchError("async_dummy", "rtr-ios-1")
        )


class TestTheRunnersColourGuardNeverFiresOnNornirsOwnWrapper:
    """T028 / FR-015 / FR-006."""

    COLOUR_ERRORS = (SyncTaskOnAsyncRunnerError, AsyncTaskOnSyncRunnerError)

    @pytest.mark.asyncio
    async def test_arun_task_on_an_async_runner_passes_the_guard(self, nr: Nornir) -> None:
        register_all(async_ios_get_config, async_get_config)

        results = await nr.arun_task(GET_CONFIG, GetConfigInput(), connection="dummy")

        assert not any(isinstance(r[0].exception, self.COLOUR_ERRORS) for r in results.values())
        assert isinstance(results["rtr-ios-1"][0].result, GetConfigOutput)

    def test_run_task_on_a_threaded_runner_passes_the_guard(self, nr: Nornir) -> None:
        register_all(sync_get_config, sync_eos_get_config)

        results = nr.with_runner(ThreadedRunner()).run_task(
            GET_CONFIG, GetConfigInput(), connection="dummy"
        )

        assert not any(isinstance(r[0].exception, self.COLOUR_ERRORS) for r in results.values())
        assert isinstance(results["rtr-ios-1"][0].result, GetConfigOutput)

    def test_run_task_on_an_async_runner_is_the_wrong_entry_point_and_says_so(
        self, nr: Nornir
    ) -> None:
        """
        The one case where the guard *should* fire (FR-006): colour comes from the entry point,
        so ``run_task`` builds a sync wrapper whatever the runner is, and an async runner is right
        to refuse it. Sync test — ``AsyncRunner.run`` owns a loop and refuses to nest in one.
        """
        register_all(async_ios_get_config)

        with pytest.raises(SyncTaskOnAsyncRunnerError, match="AsyncRunner"):
            nr.run_task(GET_CONFIG, GetConfigInput(), connection="dummy")
