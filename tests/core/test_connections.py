import asyncio
import weakref
from typing import Any, Dict, Optional

import pytest

from nornir.core import Nornir
from nornir.core.configuration import Config
from nornir.core.exceptions import (
    ConnectionAlreadyOpen,
    ConnectionLoopMismatchError,
    ConnectionNotAsync,
    ConnectionNotOpen,
    ConnectionNotSync,
    PluginAlreadyRegistered,
    PluginNotRegistered,
)
from nornir.core.inventory import Host
from nornir.core.plugins.connections import ConnectionPluginRegister
from nornir.core.task import Task


class DummyConnectionPlugin:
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
        self.connection = True
        self.hostname = hostname
        self.username = username
        self.password = password
        self.port = port
        self.platform = platform
        self.extras = extras
        self.configuration = configuration

    def close(self) -> None:
        self.connection = False


class AnotherDummyConnectionPlugin(DummyConnectionPlugin):
    pass


class AsyncDummyConnectionPlugin:
    """
    Toy async-only plugin: it implements ``AsyncConnectionPlugin`` and nothing else, which is
    what makes it a useful stand-in for a third-party async plugin.
    """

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
        self.connection = True
        self.hostname = hostname
        self.username = username
        self.password = password
        self.port = port
        self.platform = platform
        self.extras = extras
        self.configuration = configuration

    async def aclose(self) -> None:
        await asyncio.sleep(0)
        self.connection = False


class FailedConnection(Exception):
    pass


class FailingCloseConnectionPlugin(DummyConnectionPlugin):
    """Opens fine, refuses to close — the case where popping before closing loses the handle."""

    def close(self) -> None:
        raise FailedConnection("close failed")


class FailedConnectionPlugin:
    name = "fail"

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
        raise FailedConnection(f"Failed to open connection to {hostname}:{port}")

    def close(self) -> None:
        pass

    @property
    def connection(self) -> Any:
        """Used to fullfill protocol specs."""


def open_and_close_connection(task: Task, nornir_config: Config) -> None:
    task.host.open_connection("dummy", nornir_config)
    assert "dummy" in task.host.connections
    task.host.close_connection("dummy")
    assert "dummy" not in task.host.connections


def open_connection_twice(task: Task, nornir_config: Config) -> None:
    task.host.open_connection("dummy", nornir_config)
    assert "dummy" in task.host.connections
    try:
        task.host.open_connection("dummy", nornir_config)
        raise Exception("I shouldn't make it here")
    except ConnectionAlreadyOpen:
        task.host.close_connection("dummy")
        assert "dummy" not in task.host.connections


def close_not_opened_connection(task: Task) -> None:
    assert "dummy" not in task.host.connections
    try:
        task.host.close_connection("dummy")
        raise Exception("I shouldn't make it here")
    except ConnectionNotOpen:
        assert "dummy" not in task.host.connections


def failed_connection(task: Task, nornir_config: Config) -> None:
    task.host.open_connection(FailedConnectionPlugin.name, nornir_config)


def a_task(task: Task, nornir_config: Config) -> None:
    task.host.get_connection("dummy", nornir_config)


def validate_params(task: Task, conn: str, params: Dict[str, Any], nornir_config: Config) -> None:
    task.host.get_connection(conn, nornir_config)
    for k, v in params.items():
        assert getattr(task.host.connections[conn], k) == v


class Test:
    @classmethod
    def setup_class(cls) -> None:
        ConnectionPluginRegister.deregister_all()
        ConnectionPluginRegister.register("dummy", DummyConnectionPlugin)
        ConnectionPluginRegister.register("dummy2", DummyConnectionPlugin)
        ConnectionPluginRegister.register("dummy_no_overrides", DummyConnectionPlugin)
        ConnectionPluginRegister.register(FailedConnectionPlugin.name, FailedConnectionPlugin)

    def test_open_and_close_connection(self, nornir: Nornir) -> None:
        nr = nornir.filter(name="dev2.group_1")
        r = nr.run(task=open_and_close_connection, nornir_config=nornir.config)
        assert len(r) == 1
        assert not r.failed

    def test_open_connection_twice(self, nornir: Nornir) -> None:
        nr = nornir.filter(name="dev2.group_1")
        r = nr.run(task=open_connection_twice, nornir_config=nornir.config)
        assert len(r) == 1
        assert not r.failed

    def test_close_not_opened_connection(self, nornir: Nornir) -> None:
        nr = nornir.filter(name="dev2.group_1")
        r = nr.run(task=close_not_opened_connection)
        assert len(r) == 1
        assert not r.failed

    def test_failed_connection(self, nornir: Nornir) -> None:
        nr = nornir.filter(name="dev2.group_1")
        nr.run(task=failed_connection, nornir_config=nornir.config)
        assert FailedConnectionPlugin.name not in nornir.inventory.hosts["dev2.group_1"].connections

    def test_context_manager(self, nornir: Nornir) -> None:
        with nornir.filter(name="dev2.group_1") as nr:
            nr.run(task=a_task, nornir_config=nornir.config)
            assert "dummy" in nr.inventory.hosts["dev2.group_1"].connections
        assert "dummy" not in nr.inventory.hosts["dev2.group_1"].connections

    def test_validate_params_simple(self, nornir: Nornir) -> None:
        params = {
            "hostname": "localhost",
            "username": "root",
            "password": "from_group1",
            "port": 65021,
            "platform": "junos",
            "extras": {},
        }
        nr = nornir.filter(name="dev2.group_1")
        r = nr.run(
            task=validate_params,
            conn="dummy_no_overrides",
            params=params,
            nornir_config=nornir.config,
        )
        assert len(r) == 1
        assert not r.failed

    def test_validate_params_overrides(self, nornir: Nornir) -> None:
        params = {
            "port": 65021,
            "hostname": "dummy_from_parent_group",
            "username": "root",
            "password": "from_group1",
            "platform": "junos",
            "extras": {"blah": "from_group"},
        }
        nr = nornir.filter(name="dev2.group_1")
        r = nr.run(
            task=validate_params,
            conn="dummy",
            params=params,
            nornir_config=nornir.config,
        )
        assert len(r) == 1
        assert not r.failed

    def test_validate_params_overrides_groups(self, nornir: Nornir) -> None:
        params = {
            "port": 65021,
            "hostname": "dummy2_from_parent_group",
            "username": "dummy2_from_host",
            "password": "from_group1",
            "platform": "junos",
            "extras": {"blah": "from_group"},
        }
        nr = nornir.filter(name="dev2.group_1")
        r = nr.run(
            task=validate_params,
            conn="dummy2",
            params=params,
            nornir_config=nornir.config,
        )
        assert len(r) == 1
        assert not r.failed


class TestConnectionPluginsRegistration:
    def setup_method(self) -> None:
        ConnectionPluginRegister.deregister_all()
        ConnectionPluginRegister.register("dummy", DummyConnectionPlugin)
        ConnectionPluginRegister.register("another_dummy", AnotherDummyConnectionPlugin)

    def teardown_method(self) -> None:
        ConnectionPluginRegister.deregister_all()
        ConnectionPluginRegister.auto_register()

    def test_count(self) -> None:
        assert len(ConnectionPluginRegister.available) == 2

    def test_register_new(self) -> None:
        ConnectionPluginRegister.register("new_dummy", DummyConnectionPlugin)
        assert "new_dummy" in ConnectionPluginRegister.available

    def test_register_already_registered_same(self) -> None:
        ConnectionPluginRegister.register("dummy", DummyConnectionPlugin)
        assert ConnectionPluginRegister.available["dummy"] == DummyConnectionPlugin

    def test_register_already_registered_new(self) -> None:
        with pytest.raises(PluginAlreadyRegistered):
            ConnectionPluginRegister.register("dummy", AnotherDummyConnectionPlugin)

    def test_deregister_existing(self) -> None:
        ConnectionPluginRegister.deregister("dummy")
        assert len(ConnectionPluginRegister.available) == 1
        assert "dummy" not in ConnectionPluginRegister.available

    def test_deregister_nonexistent(self) -> None:
        with pytest.raises(PluginNotRegistered):
            ConnectionPluginRegister.deregister("nonexistent_dummy")

    def test_deregister_all(self) -> None:
        ConnectionPluginRegister.deregister_all()
        assert ConnectionPluginRegister.available == {}

    def test_get_plugin(self) -> None:
        assert ConnectionPluginRegister.get_plugin("dummy") == DummyConnectionPlugin
        assert ConnectionPluginRegister.get_plugin("another_dummy") == AnotherDummyConnectionPlugin
        assert len(ConnectionPluginRegister.available) == 2

    def test_nonexistent_plugin(self) -> None:
        with pytest.raises(PluginNotRegistered):
            ConnectionPluginRegister.get_plugin("nonexistent_dummy")


class TestAsyncConnections:
    def setup_method(self) -> None:
        ConnectionPluginRegister.deregister_all()
        # Both colours go into the one registry — that is the whole point of the sibling
        # protocol. `sync_dummy` implements only open/close; `async_dummy` only aopen/aclose.
        ConnectionPluginRegister.register("sync_dummy", DummyConnectionPlugin)
        ConnectionPluginRegister.register("async_dummy", AsyncDummyConnectionPlugin)

    def teardown_method(self) -> None:
        ConnectionPluginRegister.deregister_all()
        ConnectionPluginRegister.auto_register()

    @pytest.mark.asyncio
    async def test_sync_plugin_is_unbroken(self) -> None:
        """A plugin implementing only open/close still registers and still works (FR-004)."""
        host = Host(name="dev1")
        config = Config()

        assert ConnectionPluginRegister.get_plugin("sync_dummy") is DummyConnectionPlugin
        assert host.get_connection("sync_dummy", config) is True
        host.close_connection("sync_dummy")
        assert host.connections == {}

        with pytest.raises(ConnectionNotAsync, match="sync_dummy"):
            await host.aget_connection("sync_dummy", config)

    @pytest.mark.asyncio
    async def test_async_connection_is_cached(self) -> None:
        host = Host(name="dev1")
        config = Config()

        assert await host.aget_connection("async_dummy", config) is True
        conn_obj = host.connections["async_dummy"]
        assert await host.aget_connection("async_dummy", config) is True
        assert host.connections["async_dummy"] is conn_obj

    @pytest.mark.asyncio
    async def test_already_open_and_not_open_semantics(self) -> None:
        """One cache for both colours, so the existing semantics carry over unchanged."""
        host = Host(name="dev1")
        config = Config()

        await host.aopen_connection("async_dummy", config)
        with pytest.raises(ConnectionAlreadyOpen):
            await host.aopen_connection("async_dummy", config)

        # Opening "x" sync and then async conflicts too — colour does not create a namespace.
        host.open_connection("sync_dummy", config)
        with pytest.raises(ConnectionAlreadyOpen):
            await host.aopen_connection("sync_dummy", config)

        with pytest.raises(ConnectionNotOpen):
            await host.aclose_connection("never_opened")

    @pytest.mark.asyncio
    async def test_mixed_cache_closes_correctly(self) -> None:
        host = Host(name="dev1")
        config = Config()

        await host.aopen_connection("async_dummy", config)
        host.open_connection("sync_dummy", config)
        async_conn = host.connections["async_dummy"]
        sync_conn = host.connections["sync_dummy"]

        await host.aclose_connections()

        assert host.connections == {}
        assert async_conn.connection is False
        assert sync_conn.connection is False

    def test_cross_loop_reuse_raises(self) -> None:
        """
        Stays a *sync* test on purpose: it needs two distinct event loops, and a single
        pytest-asyncio test only ever has one. (quickstart Scenario 8b, FR-015)
        """
        host = Host(name="dev1")
        config = Config()

        asyncio.run(host.aopen_connection("async_dummy", config))

        # The loop record must be weak, or every closed loop is pinned for the process lifetime.
        assert isinstance(host._connection_loops["async_dummy"], weakref.ref)

        with pytest.raises(ConnectionLoopMismatchError, match="arun") as e:
            asyncio.run(host.aget_connection("async_dummy", config))

        # The advice has to be followable: the stale entry is still cached, so "reopen it"
        # alone would only earn a ConnectionAlreadyOpen.
        assert "dev1" in str(e.value)
        assert "aclose_connection" in str(e.value)

    @pytest.mark.asyncio
    async def test_a_cached_sync_connection_is_refused_by_aget(self) -> None:
        """The colour check must cover the cache-hit path, not only the open path."""
        host = Host(name="dev1")
        config = Config()

        host.get_connection("sync_dummy", config)

        with pytest.raises(ConnectionNotAsync, match="sync_dummy"):
            await host.aget_connection("sync_dummy", config)

    @pytest.mark.asyncio
    async def test_the_sync_path_refuses_an_async_only_plugin(self) -> None:
        """The mirror of ConnectionNotAsync: a named error, not a bare AttributeError."""
        host = Host(name="dev1")
        config = Config()

        with pytest.raises(ConnectionNotSync, match="async_dummy"):
            host.get_connection("async_dummy", config)
        assert host.connections == {}

        await host.aopen_connection("async_dummy", config)
        with pytest.raises(ConnectionNotSync, match="async_dummy"):
            host.close_connection("async_dummy")

        # Refused, not consumed: the connection is open and there is still a handle on it.
        assert host.connections["async_dummy"].connection is True
        await host.aclose_connection("async_dummy")
        assert host.connections == {}

    def test_close_that_raises_leaves_the_connection_cached(self) -> None:
        ConnectionPluginRegister.register("failing_close", FailingCloseConnectionPlugin)
        host = Host(name="dev1")
        config = Config()

        host.open_connection("failing_close", config)
        with pytest.raises(FailedConnection):
            host.close_connection("failing_close")

        # Popping before close() would drop the last handle on a still-open connection.
        assert host.connections["failing_close"].connection is True

    def test_cross_loop_close_of_a_live_loop_raises(self) -> None:
        """Only the loop that owns a connection may close it — and a refusal keeps the cache."""
        host = Host(name="dev1")
        config = Config()
        owner = asyncio.new_event_loop()
        try:
            owner.run_until_complete(host.aopen_connection("async_dummy", config))

            with pytest.raises(ConnectionLoopMismatchError, match="dev1"):
                asyncio.run(host.aclose_connection("async_dummy"))

            assert host.connections["async_dummy"].connection is True

            owner.run_until_complete(host.aclose_connections())
            assert host.connections == {}
        finally:
            owner.close()

    def test_a_dead_loops_connection_is_dropped_without_stopping_the_rest(self) -> None:
        host = Host(name="dev1")
        config = Config()

        asyncio.run(host.aopen_connection("async_dummy", config))  # its loop is gone afterwards
        stale = host.connections["async_dummy"]
        host.open_connection("sync_dummy", config)
        sync_conn = host.connections["sync_dummy"]

        asyncio.run(host.aclose_connections())

        # Nothing was awaited on a transport bound to a dead loop, and — the point — the entries
        # behind it were still closed instead of being abandoned behind the error.
        assert host.connections == {}
        assert stale.connection is True
        assert sync_conn.connection is False
