import os
from importlib import metadata
from typing import Any, Dict, Iterator, List, Tuple, Type, TypeVar, Union

import pytest
import ruamel.yaml

from nornir.core import Nornir
from nornir.core.inventory import (
    ConnectionOptions,
    Defaults,
    Group,
    Groups,
    Host,
    Hosts,
    Inventory,
    ParentGroups,
)
from nornir.core.plugins.tasks import TASKS_PLUGIN_PATH, TaskPluginRegister
from nornir.core.state import GlobalState
from nornir.core.task import AggregatedResult, Task

ElementType = TypeVar("ElementType", bound=Union[Group, Host])

global_data = GlobalState(dry_run=True)


def inventory_from_yaml() -> Inventory:
    dir_path = os.path.dirname(os.path.realpath(__file__))
    yml = ruamel.yaml.YAML(typ="safe")

    def get_connection_options(data: Dict[str, Any]) -> Dict[str, ConnectionOptions]:
        cp = {}
        for cn, c in data.items():
            cp[cn] = ConnectionOptions(
                hostname=c.get("hostname"),
                port=c.get("port"),
                username=c.get("username"),
                password=c.get("password"),
                platform=c.get("platform"),
                extras=c.get("extras"),
            )
        return cp

    def get_defaults() -> Defaults:
        defaults_file = f"{dir_path}/inventory_data/defaults.yaml"
        with open(defaults_file, "r") as f:
            defaults_dict = yml.load(f)

            return Defaults(
                hostname=defaults_dict.get("hostname"),
                port=defaults_dict.get("port"),
                username=defaults_dict.get("username"),
                password=defaults_dict.get("password"),
                platform=defaults_dict.get("platform"),
                data=defaults_dict.get("data"),
                connection_options=get_connection_options(
                    defaults_dict.get("connection_options", {})
                ),
            )

    def get_inventory_element(
        typ: Type[ElementType], data: Dict[str, Any], name: str, defaults: Union[Defaults, None]
    ) -> ElementType:
        return typ(
            name=name,
            hostname=data.get("hostname"),
            port=data.get("port"),
            username=data.get("username"),
            password=data.get("password"),
            platform=data.get("platform"),
            data=data.get("data"),
            groups=data.get(
                "groups"
            ),  # this is a hack, we will convert it later to the correct type
            defaults=defaults,
            connection_options=get_connection_options(data.get("connection_options", {})),
        )

    host_file = f"{dir_path}/inventory_data/hosts.yaml"
    group_file = f"{dir_path}/inventory_data/groups.yaml"

    defaults = get_defaults()

    hosts = Hosts()
    with open(host_file, "r") as f:
        hosts_dict = yml.load(f)

    for n, h in hosts_dict.items():
        hosts[n] = get_inventory_element(Host, h, n, defaults)

    groups = Groups()
    with open(group_file, "r") as f:
        groups_dict = yml.load(f)

    for n, g in groups_dict.items():
        groups[n] = get_inventory_element(Group, g, n, defaults)

    for h in hosts.values():
        h.groups = ParentGroups([groups[g] for g in h.groups])

    for g in groups.values():
        g.groups = ParentGroups([groups[g] for g in g.groups])

    return Inventory(hosts=hosts, groups=groups, defaults=defaults)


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


@pytest.fixture(scope="session", autouse=True)
def inv() -> Inventory:
    return inventory_from_yaml()


@pytest.fixture(scope="session", autouse=True)
def nornir() -> Nornir:
    """Initializes nornir"""
    return Nornir(inventory=inventory_from_yaml(), runner=SerialRunner(), data=global_data)


@pytest.fixture(scope="function", autouse=True)
def reset_data() -> None:
    global_data.dry_run = True
    global_data.reset_failed_hosts()


@pytest.fixture(scope="function", autouse=True)
def clean_task_registry() -> Iterator[None]:
    """
    Empties the task register around every test.

    ``TaskPluginRegister`` is a module-level singleton and ``InitNornir`` calls its
    ``auto_register()``, so anything a test registers — by hand or by publishing an entry point —
    would otherwise stay visible to every test that runs after it. Autouse and unconditional
    because nothing outside the task-library tests reads this register, so there is no state here
    for another test to depend on.
    """
    TaskPluginRegister.deregister_all()
    yield
    TaskPluginRegister.deregister_all()


@pytest.fixture(scope="session")
def task_entry_points_at_session_start() -> Tuple[str, ...]:
    """
    The ``nornir.tasks`` entry points visible before any test has run.

    Snapshotted at session setup rather than read on demand: a test may publish an entry point of
    its own (``tests/core/test_task_library.py`` does), and a later read would then depend on test
    ordering.
    """
    return tuple(ep.name for ep in metadata.entry_points(group=TASKS_PLUGIN_PATH))
