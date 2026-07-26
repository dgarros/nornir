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
import sys
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Callable, Iterator, Tuple

import pytest

from nornir import InitNornir
from nornir.core.exceptions import PluginAlreadyRegistered, PluginNotRegistered
from nornir.core.plugins.runners import RunnersPluginRegister
from nornir.core.plugins.tasks import TASKS_PLUGIN_PATH, TaskPluginRegister, TaskRegister
from nornir.core.task import Task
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
