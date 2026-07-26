"""
The task-library registry: registration, colour derivation, conflicts, namespace isolation and
entry-point discovery.

Models here are stdlib ``@dataclass``es on purpose. Core requires exactly two things of a model —
constructing it rejects invalid data, and ``isinstance`` against it is meaningful — so it imports no
model library and neither do its tests (research D5).

Everything below reads the register through its public accessors (``get_task`` /
``get_implementation`` / ``has_any_colour``) rather than ``_available`` / ``_definitions``: the
storage layout is private and is not what any of these tests are about.
"""

import asyncio
import functools
import importlib
import logging
import sys
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Callable, Iterator, List, Tuple, cast

import pytest

from nornir import InitNornir
from nornir.core import Nornir
from nornir.core.exceptions import (
    ImplementationColourMismatch,
    NoConnectionForHost,
    NoImplementationRegistered,
    NornirExecutionError,
    PluginAlreadyRegistered,
    PluginNotRegistered,
    TaskOutputValidationError,
)
from nornir.core.inventory import Defaults, Groups, Host, Hosts, Inventory
from nornir.core.plugins.runners import RunnersPluginRegister
from nornir.core.plugins.tasks import TASKS_PLUGIN_PATH, TaskPluginRegister, TaskRegister
from nornir.core.state import GlobalState
from nornir.core.task import AggregatedResult, Task
from nornir.core.tasks import TaskDefinition, implements
from nornir.plugins.runners import ThreadedRunner

INVENTORY_DATA = Path(__file__).resolve().parent.parent / "inventory_data"


@dataclass
class GetConfigInput:
    target: str = "running"


@dataclass
class GetConfigOutput:
    config: str


GET_CONFIG = TaskDefinition("get_config", GetConfigInput, GetConfigOutput)


@implements(GET_CONFIG, platform="ios", connection="dummy")
def sync_get_config(task: Task, params: GetConfigInput) -> GetConfigOutput:
    return GetConfigOutput(config=f"{task.host.name}:{params.target}")


@implements(GET_CONFIG, platform="eos", connection="dummy")
def sync_eos_get_config(task: Task, params: GetConfigInput) -> GetConfigOutput:
    return GetConfigOutput(config=f"{task.host.name}:{params.target}")


@implements("get_config", platform="eos", connection="dummy")
async def async_get_config(task: Task, params: GetConfigInput) -> GetConfigOutput:
    await asyncio.sleep(0)  # stands in for the await a real implementation does on the wire
    return GetConfigOutput(config=f"{task.host.name}:{params.target}")


# A `functools.partial` and a callable instance are both things `Task` accepts, so both must have
# their colour read correctly off the object rather than off a declaration.
partial_get_config = implements("get_config", platform="nxos", connection="dummy")(
    functools.partial(async_get_config)
)


class CallableGetConfig:
    async def __call__(self, task: Task, params: GetConfigInput) -> GetConfigOutput:
        await asyncio.sleep(0)
        return GetConfigOutput(config=f"{task.host.name}:{params.target}")


callable_get_config = implements("get_config", platform="junos", connection="dummy")(
    CallableGetConfig()
)


@pytest.fixture
def register() -> TaskRegister:
    """
    A throwaway register. These tests are about ``TaskRegister``'s behaviour, not about the
    singleton, and an instance of its own cannot leak anywhere.
    """
    return TaskRegister(TASKS_PLUGIN_PATH)


class TestRegistry:
    """T010."""

    def test_registration_and_lookup(self, register: TaskRegister) -> None:
        register.register_task(GET_CONFIG)
        register.register(sync_get_config)

        assert register.get_task("get_config") is GET_CONFIG
        assert (
            register.get_implementation("get_config", "ios", "dummy", is_async=False)
            is sync_get_config
        )
        assert register.has_any_colour("get_config", "ios", "dummy")
        # A miss returns None instead of raising: which coverage-gap exception applies is the
        # caller's decision, and has_any_colour() is what tells the two apart.
        assert register.get_implementation("get_config", "ios", "dummy", is_async=True) is None
        assert not register.has_any_colour("get_config", "ios", "other")

    @pytest.mark.parametrize(
        "implementation,platform,is_async",
        [
            (sync_get_config, "ios", False),
            (async_get_config, "eos", True),
            (partial_get_config, "nxos", True),
            (callable_get_config, "junos", True),
        ],
    )
    def test_colour_is_derived_from_the_callable(
        self,
        register: TaskRegister,
        implementation: Callable[..., Any],
        platform: str,
        is_async: bool,
    ) -> None:
        register.register(implementation)

        found = register.get_implementation("get_config", platform, "dummy", is_async=is_async)

        assert found is implementation
        # Filed under exactly one colour, and nothing declared it: `@implements` takes no colour.
        assert (
            register.get_implementation("get_config", platform, "dummy", is_async=not is_async)
            is None
        )

    def test_same_key_different_implementation_is_a_conflict(self, register: TaskRegister) -> None:
        @implements("get_config", platform="ios", connection="dummy")
        def other_sync_get_config(task: Task, params: GetConfigInput) -> GetConfigOutput:
            return GetConfigOutput(config="other")

        register.register(sync_get_config)

        with pytest.raises(PluginAlreadyRegistered):
            register.register(other_sync_get_config)

    def test_same_key_identical_implementation_is_accepted(self, register: TaskRegister) -> None:
        register.register(sync_get_config)
        register.register(sync_get_config)

        assert (
            register.get_implementation("get_config", "ios", "dummy", is_async=False)
            is sync_get_config
        )

    def test_the_two_colours_of_one_triple_both_register(self, register: TaskRegister) -> None:
        @implements("get_config", platform="ios", connection="dummy")
        async def async_ios_get_config(task: Task, params: GetConfigInput) -> GetConfigOutput:
            await asyncio.sleep(0)
            return GetConfigOutput(config="async")

        register.register(sync_get_config)
        # Same (name, platform, connection) as the line above, other colour. Not a conflict: this
        # is the supported way to ship both.
        register.register(async_ios_get_config)

        assert (
            register.get_implementation("get_config", "ios", "dummy", is_async=False)
            is sync_get_config
        )
        assert (
            register.get_implementation("get_config", "ios", "dummy", is_async=True)
            is async_ios_get_config
        )

    def test_a_second_contract_under_one_name_is_a_conflict(self, register: TaskRegister) -> None:
        register.register_task(GET_CONFIG)
        register.register_task(GET_CONFIG)  # the identical object: accepted silently

        with pytest.raises(PluginAlreadyRegistered):
            register.register_task(TaskDefinition("get_config", GetConfigInput, GetConfigOutput))

    def test_an_unknown_task_name_raises(self, register: TaskRegister) -> None:
        with pytest.raises(PluginNotRegistered):
            register.get_task("no_such_task")

    def test_an_implementation_that_does_not_describe_itself_is_rejected(
        self, register: TaskRegister
    ) -> None:
        def undecorated(task: Task, params: GetConfigInput) -> GetConfigOutput:
            return GetConfigOutput(config="")

        with pytest.raises(ValueError, match=r"nornir_task_name.*@implements"):
            register.register(undecorated)


class TestNamespaceIsolation:
    """
    T011. ``PluginRegister.available`` is a *class* attribute, so every plugin register in the
    process shares one namespace. This test fails the day ``TaskRegister`` is rebased onto it —
    which is the whole reason it exists (research D1).
    """

    def test_a_task_may_share_a_name_with_a_plugin(self) -> None:
        RunnersPluginRegister.auto_register()
        threaded = TaskDefinition("threaded", GetConfigInput, GetConfigOutput)

        TaskPluginRegister.register_task(threaded)

        assert TaskPluginRegister.get_task("threaded") is threaded
        assert RunnersPluginRegister.get_plugin("threaded") is ThreadedRunner


@implements("uptime", platform="ios", connection="dummy")
def uptime(task: Task, params: GetConfigInput) -> GetConfigOutput:
    return GetConfigOutput(config="up 1 day")


# A list, so auto_register()'s "one entry point publishes a whole set" arm is what gets exercised.
IMPLEMENTATIONS = [uptime]


@pytest.fixture
def published_entry_point(tmp_path: Path) -> Iterator[None]:
    """
    Publishes :data:`IMPLEMENTATIONS` through a **real** ``nornir.tasks`` entry point.

    A ``.dist-info`` directory on ``sys.path`` is what ``importlib.metadata`` actually reads, so
    discovery here runs the same code an installed implementation package would. Monkeypatching
    ``entry_points()`` instead would only prove that ``auto_register()`` calls the function we
    faked, which is not the claim FR-022 makes.
    """
    dist_info = tmp_path / "nornir_test_tasks-1.0.dist-info"
    dist_info.mkdir()
    (dist_info / "METADATA").write_text(
        "Metadata-Version: 2.1\nName: nornir-test-tasks\nVersion: 1.0\n"
    )
    (dist_info / "entry_points.txt").write_text(
        f"[{TASKS_PLUGIN_PATH}]\ntest_tasks = {__name__}:IMPLEMENTATIONS\n"
    )

    sys.path.insert(0, str(tmp_path))
    importlib.invalidate_caches()
    try:
        yield
    finally:
        sys.path.remove(str(tmp_path))
        importlib.invalidate_caches()


class TestAutoRegister:
    """T012 / FR-022 / SC-007."""

    def test_the_registry_starts_empty(
        self, task_entry_points_at_session_start: Tuple[str, ...]
    ) -> None:
        """
        Core declares the ``nornir.tasks`` group and publishes nothing into it (Constitution II),
        so a session begins with nothing for ``auto_register()`` to find. Asserted against the
        entry points rather than the register's contents because the register exposes no public
        "is empty" — and because this is the fact that would actually change if core ever shipped
        an implementation of its own.
        """
        assert task_entry_points_at_session_start == ()

    def test_a_published_implementation_is_reachable_after_InitNornir(
        self, published_entry_point: None
    ) -> None:
        assert (
            TaskPluginRegister.get_implementation("uptime", "ios", "dummy", is_async=False) is None
        )

        InitNornir(
            inventory={
                "plugin": "SimpleInventory",
                "options": {
                    "host_file": str(INVENTORY_DATA / "hosts.yaml"),
                    "group_file": str(INVENTORY_DATA / "groups.yaml"),
                    "defaults_file": str(INVENTORY_DATA / "defaults.yaml"),
                },
            },
            logging={"enabled": False},
        )

        # Nothing in this test called register(): InitNornir's auto_register() found the entry
        # point, loaded the list, and read each implementation's identity off the callable.
        assert (
            TaskPluginRegister.get_implementation("uptime", "ios", "dummy", is_async=False)
            is uptime
        )


# ------------------------------------------------------------------------------------------------
# US1 — nr.run_task(...) across a mixed fleet
# ------------------------------------------------------------------------------------------------

MIXED_FLEET = {"rtr-ios-1": "ios", "rtr-eos-1": "eos", "rtr-junos-1": "junos"}
COVERED = ("rtr-ios-1", "rtr-eos-1")
UNCOVERED = "rtr-junos-1"


@pytest.fixture
def nr() -> Nornir:
    """
    A three-host fleet, one platform each, behind a real ``ThreadedRunner``.

    Purpose-built rather than the session-wide ``nornir`` fixture: these tests are about which
    implementation each *platform* resolves to, and the shared inventory has four hosts on one
    platform. A runner of its own also means dispatch runs on worker threads, as it does for a
    user.
    """
    defaults = Defaults()
    hosts = Hosts(
        {
            name: Host(name=name, platform=platform, defaults=defaults)
            for name, platform in MIXED_FLEET.items()
        }
    )
    return Nornir(
        inventory=Inventory(hosts=hosts, groups=Groups(), defaults=defaults),
        runner=ThreadedRunner(num_workers=len(MIXED_FLEET)),
        data=GlobalState(),
    )


def register_all(*implementations: Callable[..., Any]) -> None:
    """Registers the ``get_config`` contract and the given implementations in the live singleton.

    The autouse ``clean_task_registry`` fixture empties it again around every test.
    """
    TaskPluginRegister.register_task(GET_CONFIG)
    for implementation in implementations:
        TaskPluginRegister.register(implementation)


class TestRunTask:
    """T019 / US1 acceptance 1-5 / SC-003 / SC-004."""

    def test_a_mixed_fleet_gets_typed_payloads_and_one_actionable_failure(self, nr: Nornir) -> None:
        register_all(sync_get_config, sync_eos_get_config)

        results = nr.run_task(GET_CONFIG, GetConfigInput(target="startup"), connection="dummy")

        assert isinstance(results, AggregatedResult)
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
        # Distinguishable by class, not by message text (SC-005).
        failure = results[UNCOVERED][0]
        assert isinstance(failure.exception, NoImplementationRegistered)
        message = str(failure.exception)
        assert "'junos'" in message
        assert "'dummy'" in message
        # ... and it lists what *is* registered for this task name (FR-011).
        assert "('ios', 'dummy', sync)" in message
        assert "('eos', 'dummy', sync)" in message

        with pytest.raises(NornirExecutionError):
            results.raise_on_error()

    def test_the_task_may_be_named_instead_of_handed_over(self, nr: Nornir) -> None:
        register_all(sync_get_config)

        results = nr.run_task("get_config", GetConfigInput(), connection="dummy")

        assert results["rtr-ios-1"][0].result == GetConfigOutput(config="rtr-ios-1:running")

    def test_an_unknown_task_name_is_rejected_before_dispatch(self, nr: Nornir) -> None:
        with pytest.raises(PluginNotRegistered):
            nr.run_task("no_such_task", GetConfigInput(), connection="dummy")

    def test_params_of_the_wrong_type_is_rejected_before_any_implementation_runs(
        self, nr: Nornir
    ) -> None:
        called: List[str] = []

        @implements(GET_CONFIG, platform="ios", connection="dummy")
        def counting_get_config(task: Task, params: GetConfigInput) -> GetConfigOutput:
            called.append(task.host.name)
            return GetConfigOutput(config="")

        register_all(counting_get_config)

        with pytest.raises(TypeError, match="GetConfigInput"):
            # The ignore is the point of the test: mypy rejects this call site too — it cannot
            # reconcile a str with the definition's InputT — and the runtime check is what
            # protects a caller who has no type checker.
            nr.run_task(GET_CONFIG, "running", connection="dummy")  # type: ignore[misc]

        assert called == []

    def test_an_implementation_returning_the_wrong_type_fails_only_its_own_host(
        self, nr: Nornir
    ) -> None:
        @implements(GET_CONFIG, platform="ios", connection="dummy")
        def lying_get_config(task: Task, params: GetConfigInput) -> GetConfigOutput:
            return cast("GetConfigOutput", {"config": "hostname super-secret-router"})

        register_all(lying_get_config, sync_eos_get_config)

        results = nr.run_task(GET_CONFIG, GetConfigInput(), connection="dummy")

        failure = results["rtr-ios-1"][0]
        assert isinstance(failure.exception, TaskOutputValidationError)
        assert "GetConfigOutput" in str(failure.exception)
        assert "dict" in str(failure.exception)
        # The received *type*, never the received *value* — this message lands in logs.
        assert "super-secret-router" not in str(failure.exception)

        assert not results["rtr-eos-1"].failed
        assert isinstance(results["rtr-eos-1"][0].result, GetConfigOutput)

    def test_an_implementation_of_the_other_colour_only_is_a_colour_mismatch(
        self, nr: Nornir
    ) -> None:
        register_all(async_get_config)  # eos, async

        results = nr.run_task(GET_CONFIG, GetConfigInput(), connection="dummy")

        assert isinstance(results["rtr-eos-1"][0].exception, ImplementationColourMismatch)
        # Same triple in the other colour is a *different* gap from nothing being registered.
        assert isinstance(results[UNCOVERED][0].exception, NoImplementationRegistered)

    def test_a_host_with_no_connection_at_all_says_so(self, nr: Nornir) -> None:
        register_all(sync_get_config)

        # No run-level connection, and no host carries a preferred_connection until Phase 6.
        results = nr.run_task(GET_CONFIG, GetConfigInput())

        assert set(results.failed_hosts) == set(MIXED_FLEET)
        assert isinstance(results["rtr-ios-1"][0].exception, NoConnectionForHost)

    @pytest.mark.parametrize("value", ["fail-run", "FAIL_RUN", "", "skipp"])
    def test_an_unrecognised_on_missing_never_falls_through_to_skip(
        self, nr: Nornir, value: str
    ) -> None:
        register_all(sync_get_config)

        with pytest.raises(ValueError, match=r"skip.*fail_run"):
            nr.run_task(GET_CONFIG, GetConfigInput(), connection="dummy", on_missing=value)

    def test_fail_run_is_gated_rather_than_silently_permissive(self, nr: Nornir) -> None:
        """
        The ``fail_run`` preflight pass is T030. Until it lands the gate is closed, not open:
        accepting the value and then not gating the run is the one fail-open mode this feature
        must not have.
        """
        register_all(sync_get_config)

        with pytest.raises(NotImplementedError):
            nr.run_task(GET_CONFIG, GetConfigInput(), connection="dummy", on_missing="fail_run")

    def test_the_resolved_implementation_is_logged(
        self, nr: Nornir, caplog: pytest.LogCaptureFixture
    ) -> None:
        """FR-025: which implementation was chosen must not require reading nornir's source."""
        register_all(sync_get_config)

        # InitNornir elsewhere in the suite sets propagate=False on the 'nornir' logger, and
        # caplog only ever sees what reaches the root logger.
        nornir_logger = logging.getLogger("nornir")
        propagate = nornir_logger.propagate
        nornir_logger.propagate = True
        try:
            with caplog.at_level(logging.DEBUG, logger="nornir.core"):
                nr.run_task(GET_CONFIG, GetConfigInput(), connection="dummy")
        finally:
            nornir_logger.propagate = propagate

        resolved = [r.getMessage() for r in caplog.records if "resolved to" in r.getMessage()]
        assert len(resolved) == 1
        for expected in ("'rtr-ios-1'", "'get_config'", "sync", "'ios'", "'dummy'"):
            assert expected in resolved[0]
        assert "sync_get_config" in resolved[0]


# ------------------------------------------------------------------------------------------------
# T020 — input fields named like run_task's own keywords
# ------------------------------------------------------------------------------------------------


@dataclass
class CollidingInput:
    name: str
    connection: str
    on_missing: str = "skip"


@dataclass
class CollidingOutput:
    echoed: str


COLLIDING = TaskDefinition("colliding", CollidingInput, CollidingOutput)


@implements(COLLIDING, platform="ios", connection="dummy")
def colliding_ios(task: Task, params: CollidingInput) -> CollidingOutput:
    return CollidingOutput(echoed=f"{params.name}/{params.connection}/{params.on_missing}")


class TestInputFieldNamesDoNotCollide:
    """
    T020. ``params`` is one instance and never ``**kwargs``, so a contract may have fields called
    ``name``, ``connection`` or ``on_missing`` — all of which are keyword parameters of
    ``run_task`` itself. Under a ``**kwargs`` form those fields would be permanently unreachable.
    """

    def test_input_fields_may_be_named_like_run_task_keywords(self, nr: Nornir) -> None:
        TaskPluginRegister.register_task(COLLIDING)
        TaskPluginRegister.register(colliding_ios)

        results = nr.run_task(
            COLLIDING,
            CollidingInput(name="acl-42", connection="napalm", on_missing="fail_run"),
            connection="dummy",
            name="a label of its own",
        )

        payload = results["rtr-ios-1"][0].result
        assert isinstance(payload, CollidingOutput)
        # Every field arrived intact, and none of them changed how the run itself behaved: the
        # run resolved over "dummy", took its label from the keyword, and was not gated.
        assert payload.echoed == "acl-42/napalm/fail_run"
        assert results.name == "a label of its own"
