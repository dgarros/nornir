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
from typing import Any, ClassVar, Dict, List, Optional, cast

import pytest

from nornir.core import Nornir
from nornir.core.configuration import Config
from nornir.core.exceptions import (
    AsyncTaskOnSyncRunnerError,
    ConnectionLoopMismatchError,
    ConnectionNotAsync,
    CoverageGap,
    ImplementationColourMismatch,
    NoConnectionForHost,
    NoImplementationRegistered,
    PluginNotRegistered,
    RunnerNotAsyncError,
    SyncTaskOnAsyncRunnerError,
    TaskCoverageError,
    TaskLibraryError,
    TaskOutputValidationError,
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
    RecordingProcessor,
    async_get_config,
    only_covered,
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
    async def test_an_implementation_returning_the_wrong_type_fails_only_its_own_host(
        self, nr: Nornir
    ) -> None:
        """
        FR-010 / SC-004 on *this* entry point. The check lives in ``_alibrary_task``, a separate
        wrapper from the synchronous one, so the sync test of the same rule proves nothing here.
        """

        @implements(GET_CONFIG, platform="ios", connection="dummy")
        async def alying_get_config(task: Task, params: GetConfigInput) -> GetConfigOutput:
            await asyncio.sleep(0)
            return cast("GetConfigOutput", {"config": "hostname super-secret-router"})

        register_all(alying_get_config, async_get_config)

        results = await nr.arun_task(GET_CONFIG, GetConfigInput(), connection="dummy")

        failure = results["rtr-ios-1"][0]
        assert isinstance(failure.exception, TaskOutputValidationError)
        assert "GetConfigOutput" in str(failure.exception)
        assert "dict" in str(failure.exception)
        # The received *type*, never the received *value* — this message lands in logs.
        assert "super-secret-router" not in str(failure.exception)

        # Only that host: eos returned the contract's model and completed normally.
        assert not results["rtr-eos-1"].failed
        assert isinstance(results["rtr-eos-1"][0].result, GetConfigOutput)
        assert set(results.failed_hosts) == {"rtr-ios-1", UNCOVERED}

    @pytest.mark.asyncio
    async def test_an_unknown_task_name_is_rejected_before_dispatch(self, nr: Nornir) -> None:
        """SC-003 on this entry point: the shared pre-dispatch checks are actually reached."""
        with pytest.raises(PluginNotRegistered):
            await nr.arun_task("no_such_task", GetConfigInput(), connection="dummy")

    @pytest.mark.asyncio
    async def test_params_of_the_wrong_type_is_rejected_before_any_implementation_runs(
        self, nr: Nornir
    ) -> None:
        called: List[str] = []

        @implements(GET_CONFIG, platform="ios", connection="dummy")
        async def counting_get_config(task: Task, params: GetConfigInput) -> GetConfigOutput:
            await asyncio.sleep(0)
            called.append(task.host.name)  # pragma: no cover - must never be reached
            return GetConfigOutput(config="")

        register_all(counting_get_config)

        with pytest.raises(TypeError, match="GetConfigInput"):
            # The ignore is the point of the test: mypy rejects this call site too — it cannot
            # reconcile a str with the definition's InputT — and the runtime check is what
            # protects a caller who has no type checker.
            await nr.arun_task(GET_CONFIG, "running", connection="dummy")  # type: ignore[misc]

        assert called == []

    @pytest.mark.asyncio
    async def test_a_host_with_no_connection_at_all_says_so(self, nr: Nornir) -> None:
        register_all(async_ios_get_config)

        # No run-level connection, and no host in this fleet carries a preferred_connection.
        results = await nr.arun_task(GET_CONFIG, GetConfigInput())

        assert set(results.failed_hosts) == set(MIXED_FLEET)
        assert isinstance(results["rtr-ios-1"][0].exception, NoConnectionForHost)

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
    async def test_an_unrecognised_on_missing_runs_nothing_at_all(self, nr: Nornir) -> None:
        """FR-024's substance on the async path: it raises *before* the change goes out."""
        called: List[str] = []

        @implements(GET_CONFIG, platform="ios", connection="dummy")
        async def counting_get_config(task: Task, params: GetConfigInput) -> GetConfigOutput:
            await asyncio.sleep(0)
            called.append(task.host.name)  # pragma: no cover - must never be reached
            return GetConfigOutput(config="")

        register_all(counting_get_config)

        with pytest.raises(ValueError, match=r"skip.*fail_run"):
            await nr.arun_task(
                GET_CONFIG, GetConfigInput(), connection="dummy", on_missing="fail-run"
            )

        assert called == []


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
        T051 / SC-012. The one case where the guard *should* fire (FR-006): colour comes from the
        entry point, so ``run_task`` builds a sync wrapper whatever the runner is, and an async
        runner is right to refuse it. Sync test — ``AsyncRunner.run`` owns a loop and refuses to
        nest in one.

        The default message for this guard names the sync callable and says to rewrite it with
        ``async def``. On this path that callable is nornir's own private wrapper, so the message
        must instead name what *this* caller can do: use the other entry point.
        """
        register_all(async_ios_get_config)

        with pytest.raises(SyncTaskOnAsyncRunnerError, match="AsyncRunner") as e:
            nr.run_task(GET_CONFIG, GetConfigInput(), connection="dummy")

        message = str(e.value)
        assert "await nr.arun_task('get_config', ...)" in message
        # The whole point: the caller has never heard of nornir's private wrapper and cannot act
        # on advice to redefine it.
        assert "_library_task" not in message
        # No cause, because there is no earlier exception to chain: this is a pre-check, not a
        # rewrite of the runner's own refusal. Nothing was dispatched, so no frame is lost.
        assert e.value.__cause__ is None

    def test_the_wrong_entry_point_emits_no_processor_hooks(self, nr: Nornir) -> None:
        """
        The invariant ``_prepare_task_run`` promises, on the one path that used to break it: a bad
        call never emits a ``task_started`` it will not follow with a ``task_completed``. Letting
        ``AsyncRunner.arun`` refuse from inside ``runner.run()`` fired ``task_started`` and then
        never reached ``_finalize_run``, so the pair was orphaned.
        """
        register_all(async_ios_get_config)
        recorder = RecordingProcessor()

        with pytest.raises(SyncTaskOnAsyncRunnerError):
            nr.with_processors([recorder]).run_task(
                GET_CONFIG, GetConfigInput(), connection="dummy"
            )

        assert recorder.events == []

    def test_the_plain_run_path_keeps_its_own_message(self, nr: Nornir) -> None:
        """
        The re-raise is scoped to ``run_task``. A user who wrote a sync task and handed it to
        ``nr.run()`` on an async runner *should* still be told to define it with ``async def`` —
        ``arun_task`` would mean nothing to them.
        """

        def a_task_of_my_own(task: Task) -> str:
            return task.host.name  # pragma: no cover - must never be reached

        with pytest.raises(SyncTaskOnAsyncRunnerError) as e:
            nr.run(a_task_of_my_own)

        message = str(e.value)
        assert "a_task_of_my_own" in message
        assert "'async def'" in message
        assert "arun_task" not in message


# ------------------------------------------------------------------------------------------------
# US3 — the same gate, on the async entry point
# ------------------------------------------------------------------------------------------------


class AsyncSpyConnectionPlugin:
    """
    The async twin of ``test_task_library.SpyConnectionPlugin``: records every ``aopen`` so "no
    device was contacted" is assertable on this path too.
    """

    opened: ClassVar[List[Optional[str]]] = []
    connection: Any = None

    async def aopen(
        self,
        hostname: Optional[str],
        username: Optional[str],
        password: Optional[str],
        port: Optional[int],
        platform: Optional[str],
        extras: Optional[Dict[str, Any]] = None,
        configuration: Optional[Config] = None,
    ) -> None:
        await asyncio.sleep(0)
        AsyncSpyConnectionPlugin.opened.append(platform)
        self.connection = True

    async def aclose(self) -> None:
        await asyncio.sleep(0)


async def _aopen_a_connection_and_report(task: Task, params: GetConfigInput) -> GetConfigOutput:
    await task.host.aget_connection("spy", task.nornir.config)
    return GetConfigOutput(config=task.host.name)


@implements(GET_CONFIG, platform="ios", connection="spy")
async def aspy_ios_get_config(task: Task, params: GetConfigInput) -> GetConfigOutput:
    return await _aopen_a_connection_and_report(task, params)


@implements(GET_CONFIG, platform="eos", connection="spy")
async def aspy_eos_get_config(task: Task, params: GetConfigInput) -> GetConfigOutput:
    return await _aopen_a_connection_and_report(task, params)


class TestPreflightOnTheAsyncEntryPoint:
    """T030 / T031 / US3 acceptance 1-5 on ``arun_task``."""

    def setup_method(self) -> None:
        AsyncSpyConnectionPlugin.opened.clear()
        ConnectionPluginRegister.deregister_all()
        ConnectionPluginRegister.register("spy", AsyncSpyConnectionPlugin)

    def teardown_method(self) -> None:
        ConnectionPluginRegister.deregister_all()
        ConnectionPluginRegister.auto_register()
        AsyncSpyConnectionPlugin.opened.clear()

    @pytest.mark.asyncio
    async def test_one_uncovered_host_aborts_the_run_and_contacts_no_device(
        self, nr: Nornir
    ) -> None:
        register_all(aspy_ios_get_config, aspy_eos_get_config)

        with pytest.raises(TaskCoverageError) as e:
            await nr.arun_task(
                GET_CONFIG, GetConfigInput(), connection="spy", on_missing="fail_run"
            )

        assert set(e.value.uncovered) == {UNCOVERED}
        assert AsyncSpyConnectionPlugin.opened == []

    @pytest.mark.asyncio
    async def test_the_spy_does_see_a_device_being_contacted_without_the_gate(
        self, nr: Nornir
    ) -> None:
        """The control: an empty spy would otherwise prove nothing about the gate."""
        register_all(aspy_ios_get_config, aspy_eos_get_config)

        results = await nr.arun_task(GET_CONFIG, GetConfigInput(), connection="spy")

        assert sorted(AsyncSpyConnectionPlugin.opened, key=str) == ["eos", "ios"]
        # US3 acceptance 4: "skip" did not abort.
        assert set(results) == set(MIXED_FLEET)
        assert set(results.failed_hosts) == {UNCOVERED}

    @pytest.mark.asyncio
    async def test_every_uncovered_host_is_named_with_the_right_kind(self, nr: Nornir) -> None:
        """
        US3 acceptance 2 / FR-018. Note the colours are the mirror image of the sync case: here it
        is the *sync*-only host that is the wrong colour, resolved through the same helpers.
        """
        register_all(async_ios_get_config, sync_eos_get_config)

        with pytest.raises(TaskCoverageError) as e:
            await nr.arun_task(
                GET_CONFIG, GetConfigInput(), connection="dummy", on_missing="fail_run"
            )

        assert e.value.uncovered == {
            "rtr-eos-1": CoverageGap(
                host="rtr-eos-1",
                platform="eos",
                connection="dummy",
                kind="wrong_colour",
                available_colour="sync",
            ),
            UNCOVERED: CoverageGap(
                host=UNCOVERED,
                platform="junos",
                connection="dummy",
                kind="not_registered",
                available_colour=None,
            ),
        }

    @pytest.mark.asyncio
    async def test_a_host_with_no_connection_at_all_is_its_own_kind(self, nr: Nornir) -> None:
        register_all(async_ios_get_config)

        with pytest.raises(TaskCoverageError) as e:
            await nr.arun_task(GET_CONFIG, GetConfigInput(), on_missing="fail_run")

        assert set(e.value.uncovered) == set(MIXED_FLEET)
        assert {gap.kind for gap in e.value.uncovered.values()} == {"no_connection"}

    @pytest.mark.asyncio
    async def test_full_coverage_proceeds_exactly_as_it_would_without_the_gate(
        self, nr: Nornir
    ) -> None:
        """US3 acceptance 3."""
        register_all(async_ios_get_config, async_get_config)
        covered = nr.filter(filter_func=only_covered)

        gated = await covered.arun_task(
            GET_CONFIG, GetConfigInput(), connection="dummy", on_missing="fail_run"
        )
        ungated = await covered.arun_task(GET_CONFIG, GetConfigInput(), connection="dummy")

        assert not gated.failed
        assert set(gated) == set(COVERED)
        assert {name: r[0].result for name, r in gated.items()} == {
            name: r[0].result for name, r in ungated.items()
        }

    @pytest.mark.asyncio
    async def test_a_coverage_failure_emits_no_processor_hooks(self, nr: Nornir) -> None:
        register_all(async_ios_get_config)
        recorder = RecordingProcessor()

        with pytest.raises(TaskCoverageError):
            await nr.with_processors([recorder]).arun_task(
                GET_CONFIG, GetConfigInput(), connection="dummy", on_missing="fail_run"
            )

        assert recorder.events == []

    @pytest.mark.asyncio
    @pytest.mark.parametrize("value", ["fail-run", "FAIL_RUN", "", "skipp"])
    async def test_a_misspelled_gate_raises_instead_of_running_the_change(
        self, nr: Nornir, value: str
    ) -> None:
        """US3 acceptance 5, asserted against the spy rather than against the raise alone."""
        register_all(aspy_ios_get_config, aspy_eos_get_config)

        with pytest.raises(ValueError, match=r"skip.*fail_run"):
            await nr.arun_task(GET_CONFIG, GetConfigInput(), connection="spy", on_missing=value)

        assert AsyncSpyConnectionPlugin.opened == []

    @pytest.mark.asyncio
    async def test_a_sync_only_runner_is_rejected_before_the_gate_is_even_reached(
        self, nr: Nornir
    ) -> None:
        """
        Ordering: the runner check comes first, so a coverage-clean fleet on a sync runner still
        gets the message about the runner rather than one about coverage.
        """
        register_all(aspy_ios_get_config, aspy_eos_get_config)

        with pytest.raises(RunnerNotAsyncError):
            await nr.with_runner(ThreadedRunner()).arun_task(
                GET_CONFIG, GetConfigInput(), connection="spy", on_missing="fail_run"
            )


class TestPreflightAndDispatchCannotDisagreeOnTheAsyncPath:
    """T032 / critique E4, on ``arun_task``."""

    @pytest.mark.asyncio
    async def test_preflight_reports_exactly_the_hosts_that_fail_under_skip(
        self, nr: Nornir
    ) -> None:
        register_all(async_ios_get_config, sync_eos_get_config)

        # Gated first: a "skip" run records its failures in nr.data.failed_hosts, which would then
        # shrink the second run's host selection — and the preflight walks that same selection.
        with pytest.raises(TaskCoverageError) as e:
            await nr.arun_task(
                GET_CONFIG, GetConfigInput(), connection="dummy", on_missing="fail_run"
            )
        skipped = await nr.arun_task(GET_CONFIG, GetConfigInput(), connection="dummy")

        failed_on_coverage = {
            name for name, r in skipped.items() if isinstance(r[0].exception, TaskLibraryError)
        }
        assert set(e.value.uncovered) == failed_on_coverage
        # Guards the assertion above against passing because both sides are empty.
        assert failed_on_coverage == {"rtr-eos-1", UNCOVERED}
        assert not skipped["rtr-ios-1"].failed

    @pytest.mark.asyncio
    async def test_a_host_that_passes_preflight_never_fails_on_coverage_during_the_run(
        self, nr: Nornir
    ) -> None:
        register_all(async_ios_get_config, async_get_config)
        covered = nr.filter(filter_func=only_covered)

        results = await covered.arun_task(
            GET_CONFIG, GetConfigInput(), connection="dummy", on_missing="fail_run"
        )

        assert not results.failed
        assert all(r[0].exception is None for r in results.values())
        assert set(results) == set(COVERED)
