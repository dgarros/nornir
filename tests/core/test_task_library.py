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
from typing import Any, Callable, ClassVar, Dict, Iterator, List, Optional, Tuple, cast

import pytest

from nornir import InitNornir
from nornir.core import Nornir
from nornir.core.configuration import Config
from nornir.core.exceptions import (
    CoverageGap,
    ImplementationColourMismatch,
    NoConnectionForHost,
    NoImplementationRegistered,
    NornirExecutionError,
    PluginAlreadyRegistered,
    PluginNotRegistered,
    TaskCoverageError,
    TaskLibraryError,
    TaskOutputValidationError,
)
from nornir.core.inventory import (
    Defaults,
    Group,
    Groups,
    Host,
    Hosts,
    Inventory,
    ParentGroups,
)
from nornir.core.plugins.connections import ConnectionPluginRegister
from nornir.core.plugins.runners import RunnersPluginRegister
from nornir.core.plugins.tasks import TASKS_PLUGIN_PATH, TaskPluginRegister, TaskRegister
from nornir.core.state import GlobalState
from nornir.core.task import AggregatedResult, MultiResult, Task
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

    def test_stacking_implements_on_one_callable_is_rejected(self) -> None:
        """
        The three identifying attributes hold one value each, so a second ``@implements`` on the
        same callable could only overwrite the first: the outermost pair would register and every
        inner one would vanish without a word. One function per pair, or a shared helper.
        """

        def impl(task: Task, params: GetConfigInput) -> GetConfigOutput:
            return GetConfigOutput(config="")  # pragma: no cover - never registered

        marked = implements(GET_CONFIG, platform="eos", connection="dummy")(impl)

        with pytest.raises(ValueError, match=r"already marked.*'eos'.*one function per") as e:
            implements(GET_CONFIG, platform="ios", connection="dummy")(marked)

        # Both pairs are named, so the author can see which two collided.
        assert "'ios'" in str(e.value)
        # The first mark is untouched: the guard raises before it writes anything.
        assert cast("Any", marked).nornir_platform == "eos"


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

        # No run-level connection, and no host in this fleet carries a preferred_connection.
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

    def test_an_unrecognised_on_missing_runs_nothing_at_all(self, nr: Nornir) -> None:
        """
        The half of FR-024 that matters: not merely that it raises, but that the change did not
        run. A typo on a safety gate that raised *after* dispatching would fail open.
        """
        called: List[str] = []

        @implements(GET_CONFIG, platform="ios", connection="dummy")
        def counting_get_config(task: Task, params: GetConfigInput) -> GetConfigOutput:
            called.append(task.host.name)  # pragma: no cover - must never be reached
            return GetConfigOutput(config="")

        register_all(counting_get_config)

        with pytest.raises(ValueError, match=r"skip.*fail_run"):
            nr.run_task(GET_CONFIG, GetConfigInput(), connection="dummy", on_missing="fail-run")

        assert called == []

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

    def test_the_input_model_never_reaches_the_log(
        self, nr: Nornir, caplog: pytest.LogCaptureFixture
    ) -> None:
        """
        A task's input model is exactly where a credential, a token or a config payload lives, so
        the INFO line that announces a run reports the model's *type*, never its repr — the same
        rule ``TaskOutputValidationError`` already follows on the output side.
        """
        register_all(sync_get_config)

        nornir_logger = logging.getLogger("nornir")
        propagate = nornir_logger.propagate
        nornir_logger.propagate = True
        try:
            with caplog.at_level(logging.INFO, logger="nornir.core"):
                nr.run_task(GET_CONFIG, GetConfigInput(target="s3cret-token"), connection="dummy")
        finally:
            nornir_logger.propagate = propagate

        messages = [r.getMessage() for r in caplog.records]
        assert messages  # the run really was logged, so the assertion below has something to bite
        assert not any("s3cret-token" in m for m in messages)

        # Still the useful facts: the task, the resolved connection, the input model's type and
        # the host count.
        running = [m for m in messages if m.startswith("Running task")]
        assert len(running) == 1
        for expected in ("'get_config'", "'dummy'", "GetConfigInput", "3 hosts"):
            assert expected in running[0]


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


# ------------------------------------------------------------------------------------------------
# US3 — on_missing="fail_run": abort a change-bearing run up front
# ------------------------------------------------------------------------------------------------


class SpyConnectionPlugin:
    """
    A connection plugin that records every ``open``, so "no device was contacted" is an assertion
    rather than a hope. Class-level record because the plugin register stores the *class* and
    instantiates one per host connection.
    """

    opened: ClassVar[List[Optional[str]]] = []
    connection: Any = None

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
        # The platform, not the hostname: these fixture hosts carry a name and a platform only.
        SpyConnectionPlugin.opened.append(platform)
        self.connection = True

    def close(self) -> None:
        pass


def _open_a_connection_and_report(task: Task, params: GetConfigInput) -> GetConfigOutput:
    """The body both spy implementations share — one per platform, because ``@implements``
    registers per ``(platform, connection)`` and decorating one callable twice would overwrite
    its identity."""
    task.host.get_connection("spy", task.nornir.config)
    return GetConfigOutput(config=task.host.name)


@implements(GET_CONFIG, platform="ios", connection="spy")
def spy_ios_get_config(task: Task, params: GetConfigInput) -> GetConfigOutput:
    return _open_a_connection_and_report(task, params)


@implements(GET_CONFIG, platform="eos", connection="spy")
def spy_eos_get_config(task: Task, params: GetConfigInput) -> GetConfigOutput:
    return _open_a_connection_and_report(task, params)


class RecordingProcessor:
    """Records which hooks fired, so "no ``task_started`` without a ``task_completed``" is
    assertable. Implements the whole :obj:`nornir.core.processor.Processor` protocol because
    ``Processors`` calls every method."""

    def __init__(self) -> None:
        self.events: List[str] = []

    def task_started(self, task: Task) -> None:
        self.events.append("task_started")

    def task_completed(self, task: Task, result: AggregatedResult) -> None:
        self.events.append("task_completed")

    def task_instance_started(self, task: Task, host: Host) -> None:
        self.events.append("task_instance_started")

    def task_instance_completed(self, task: Task, host: Host, result: MultiResult) -> None:
        self.events.append("task_instance_completed")

    def subtask_instance_started(self, task: Task, host: Host) -> None:
        self.events.append("subtask_instance_started")

    def subtask_instance_completed(self, task: Task, host: Host, result: MultiResult) -> None:
        self.events.append("subtask_instance_completed")


def only_covered(host: Host, **kwargs: Any) -> bool:
    return host.name in COVERED


class TestPreflight:
    """T030 / T031 / US3 acceptance 1-5 / FR-012 / FR-018 / SC-006."""

    def setup_method(self) -> None:
        SpyConnectionPlugin.opened.clear()
        ConnectionPluginRegister.deregister_all()
        ConnectionPluginRegister.register("spy", SpyConnectionPlugin)

    def teardown_method(self) -> None:
        ConnectionPluginRegister.deregister_all()
        ConnectionPluginRegister.auto_register()
        SpyConnectionPlugin.opened.clear()

    def test_one_uncovered_host_aborts_the_run_and_contacts_no_device(self, nr: Nornir) -> None:
        """US3 acceptance 1. ``rtr-junos-1`` has nothing registered over ``spy``."""
        register_all(spy_ios_get_config, spy_eos_get_config)

        with pytest.raises(TaskCoverageError) as e:
            nr.run_task(GET_CONFIG, GetConfigInput(), connection="spy", on_missing="fail_run")

        assert set(e.value.uncovered) == {UNCOVERED}
        # The substance of FR-012: not one connection was opened, not even for the two hosts that
        # *were* covered.
        assert SpyConnectionPlugin.opened == []

    def test_the_spy_does_see_a_device_being_contacted_without_the_gate(self, nr: Nornir) -> None:
        """
        The control for the test above. Without it, an assertion on an empty spy would pass just as
        well if the spy were wired up wrong and never recorded anything at all.
        """
        register_all(spy_ios_get_config, spy_eos_get_config)

        results = nr.run_task(GET_CONFIG, GetConfigInput(), connection="spy")

        assert sorted(SpyConnectionPlugin.opened, key=str) == ["eos", "ios"]
        # US3 acceptance 4: "skip" did not abort — the uncovered host simply failed on its own.
        assert set(results) == set(MIXED_FLEET)
        assert set(results.failed_hosts) == {UNCOVERED}

    def test_every_uncovered_host_is_named_with_the_right_kind(self, nr: Nornir) -> None:
        """US3 acceptance 2 / FR-018: per host, *which* gap kind — and the available colour only
        where there is another colour to name."""
        register_all(sync_get_config, async_get_config)  # ios sync; eos async-only; junos nothing

        with pytest.raises(TaskCoverageError) as e:
            nr.run_task(GET_CONFIG, GetConfigInput(), connection="dummy", on_missing="fail_run")

        assert e.value.uncovered == {
            "rtr-eos-1": CoverageGap(
                host="rtr-eos-1",
                platform="eos",
                connection="dummy",
                kind="wrong_colour",
                available_colour="async",
            ),
            UNCOVERED: CoverageGap(
                host=UNCOVERED,
                platform="junos",
                connection="dummy",
                kind="not_registered",
                available_colour=None,
            ),
        }
        message = str(e.value)
        assert "2 host(s)" in message
        assert "rtr-eos-1 (wrong_colour: only async is registered)" in message
        assert f"{UNCOVERED} (not_registered)" in message
        assert "on_missing='skip'" in message

    def test_a_host_with_no_connection_at_all_is_its_own_kind(self, nr: Nornir) -> None:
        register_all(sync_get_config)

        # No run-level connection, and no host in this fleet carries a preferred_connection.
        with pytest.raises(TaskCoverageError) as e:
            nr.run_task(GET_CONFIG, GetConfigInput(), on_missing="fail_run")

        assert set(e.value.uncovered) == set(MIXED_FLEET)
        assert {gap.kind for gap in e.value.uncovered.values()} == {"no_connection"}
        # Nothing was resolved, so the gap reports no connection rather than inventing one.
        assert all(gap.connection is None for gap in e.value.uncovered.values())

    def test_full_coverage_proceeds_exactly_as_it_would_without_the_gate(self, nr: Nornir) -> None:
        """US3 acceptance 3."""
        register_all(spy_ios_get_config, spy_eos_get_config)
        covered = nr.filter(filter_func=only_covered)

        gated = covered.run_task(
            GET_CONFIG, GetConfigInput(), connection="spy", on_missing="fail_run"
        )
        ungated = covered.run_task(GET_CONFIG, GetConfigInput(), connection="spy")

        assert not gated.failed
        assert set(gated) == set(COVERED)
        assert {name: r[0].result for name, r in gated.items()} == {
            name: r[0].result for name, r in ungated.items()
        }

    def test_a_coverage_failure_emits_no_processor_hooks(self, nr: Nornir) -> None:
        """
        Preflight runs before ``_prepare_run``, so it cannot leave a ``task_started`` behind with
        no matching ``task_completed`` — the state a processor writing to an external system would
        never recover from.
        """
        register_all(sync_get_config)
        recorder = RecordingProcessor()

        with pytest.raises(TaskCoverageError):
            nr.with_processors([recorder]).run_task(
                GET_CONFIG, GetConfigInput(), connection="dummy", on_missing="fail_run"
            )

        assert recorder.events == []

    @pytest.mark.parametrize("value", ["fail-run", "FAIL_RUN", "", "skipp"])
    def test_a_misspelled_gate_raises_instead_of_running_the_change(
        self, nr: Nornir, value: str
    ) -> None:
        """
        US3 acceptance 5. Registered over ``spy``, so the assertion is not merely that it raised
        but that the change-bearing implementation never reached a device.
        """
        register_all(spy_ios_get_config, spy_eos_get_config)

        with pytest.raises(ValueError, match=r"skip.*fail_run"):
            nr.run_task(GET_CONFIG, GetConfigInput(), connection="spy", on_missing=value)

        assert SpyConnectionPlugin.opened == []


class TestPreflightAndDispatchCannotDisagree:
    """T032 / critique E4: one set of ``_resolve_*`` helpers, two consumption styles."""

    def test_preflight_reports_exactly_the_hosts_that_fail_under_skip(self, nr: Nornir) -> None:
        register_all(sync_get_config, async_get_config)  # ios sync; eos async-only; junos nothing

        # Gated first: a "skip" run records its failures in nr.data.failed_hosts, which would then
        # shrink the second run's host selection — and the preflight walks that same selection.
        with pytest.raises(TaskCoverageError) as e:
            nr.run_task(GET_CONFIG, GetConfigInput(), connection="dummy", on_missing="fail_run")
        skipped = nr.run_task(GET_CONFIG, GetConfigInput(), connection="dummy")

        failed_on_coverage = {
            name for name, r in skipped.items() if isinstance(r[0].exception, TaskLibraryError)
        }
        assert set(e.value.uncovered) == failed_on_coverage
        # Guards the assertion above against passing because both sides are empty.
        assert failed_on_coverage == {"rtr-eos-1", UNCOVERED}
        assert not skipped["rtr-ios-1"].failed

    def test_a_host_that_passes_preflight_never_fails_on_coverage_during_the_run(
        self, nr: Nornir
    ) -> None:
        register_all(sync_get_config, sync_eos_get_config)
        covered = nr.filter(filter_func=only_covered)

        results = covered.run_task(
            GET_CONFIG, GetConfigInput(), connection="dummy", on_missing="fail_run"
        )

        assert not results.failed
        assert all(r[0].exception is None for r in results.values())
        assert set(results) == set(COVERED)


# ------------------------------------------------------------------------------------------------
# T039 / US4 — the connection precedence chain
# ------------------------------------------------------------------------------------------------


@implements(GET_CONFIG, platform="ios", connection="conn_a")
def conn_a_get_config(task: Task, params: GetConfigInput) -> GetConfigOutput:
    return GetConfigOutput(config=f"{task.host.name}:conn_a")


@implements(GET_CONFIG, platform="ios", connection="conn_b")
def conn_b_get_config(task: Task, params: GetConfigInput) -> GetConfigOutput:
    return GetConfigOutput(config=f"{task.host.name}:conn_b")


PREFERENCES = {"own": "conn_b", "from_group": "conn_b", "from_defaults": "conn_a"}


@pytest.fixture
def preferring_nr() -> Nornir:
    """
    Three hosts on one platform whose preferred connection comes from a different level each:
    the host itself, a group, and the defaults.
    """
    defaults = Defaults(preferred_connection="conn_a")
    group = Group(name="prefers_b", preferred_connection="conn_b", defaults=defaults)
    hosts = Hosts(
        {
            "own": Host(
                name="own", platform="ios", defaults=defaults, preferred_connection="conn_b"
            ),
            "from_group": Host(
                name="from_group",
                platform="ios",
                groups=ParentGroups([group]),
                defaults=defaults,
            ),
            "from_defaults": Host(name="from_defaults", platform="ios", defaults=defaults),
        }
    )
    return Nornir(
        inventory=Inventory(hosts=hosts, groups=Groups({"prefers_b": group}), defaults=defaults),
        runner=ThreadedRunner(num_workers=len(hosts)),
        data=GlobalState(),
    )


class TestPreferredConnection:
    """T039 / US4 acceptance 1-4 / FR-009."""

    def test_each_host_runs_its_own_resolved_connection(self, preferring_nr: Nornir) -> None:
        """US4 acceptance 1 and 2: declared on the host, on a group, or on the defaults."""
        register_all(conn_a_get_config, conn_b_get_config)

        results = preferring_nr.run_task(GET_CONFIG, GetConfigInput())

        assert not results.failed
        assert {name: r[0].result.config for name, r in results.items()} == {
            name: f"{name}:{connection}" for name, connection in PREFERENCES.items()
        }

    def test_a_run_level_connection_overrides_every_host_preference(
        self, preferring_nr: Nornir
    ) -> None:
        """US4 acceptance 3."""
        register_all(conn_a_get_config, conn_b_get_config)

        results = preferring_nr.run_task(GET_CONFIG, GetConfigInput(), connection="conn_a")

        assert not results.failed
        assert {name: r[0].result.config for name, r in results.items()} == {
            name: f"{name}:conn_a" for name in PREFERENCES
        }

    def test_a_host_with_no_preference_anywhere_fails_with_no_connection_for_host(self) -> None:
        """
        US4 acceptance 4. Nothing declares a preference at any of the three levels, so this is the
        graceful per-host failure rather than an AttributeError from reading the attribute.
        """
        register_all(conn_a_get_config)
        defaults = Defaults()
        group = Group(name="silent", defaults=defaults)
        host = Host(name="no-pref", platform="ios", groups=ParentGroups([group]), defaults=defaults)
        nr = Nornir(
            inventory=Inventory(
                hosts=Hosts({"no-pref": host}),
                groups=Groups({"silent": group}),
                defaults=defaults,
            ),
            runner=ThreadedRunner(num_workers=1),
            data=GlobalState(),
        )

        results = nr.run_task(GET_CONFIG, GetConfigInput())

        assert isinstance(results["no-pref"][0].exception, NoConnectionForHost)

    def test_preflight_sees_the_same_preferences_dispatch_does(self, preferring_nr: Nornir) -> None:
        """
        ``fail_run`` walks the same ``_resolve_connection``, so registering only one of the two
        connections must gate exactly the hosts that prefer the other one.
        """
        register_all(conn_a_get_config)  # ios/conn_a only

        with pytest.raises(TaskCoverageError) as e:
            preferring_nr.run_task(GET_CONFIG, GetConfigInput(), on_missing="fail_run")

        assert set(e.value.uncovered) == {"own", "from_group"}
        assert {gap.connection for gap in e.value.uncovered.values()} == {"conn_b"}
