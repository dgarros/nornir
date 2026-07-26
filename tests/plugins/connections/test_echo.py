"""
US5: the reference async connection plugin, end to end against a loopback TCP echo server.

**Why the server gets its own thread and loop.** ``nr.run()`` owns an event loop for the length
of the call (``asyncio.run``), so a server started in the test's own loop would not be serving
while the runner's loop is the one running. One background thread with one long-lived loop
serves the sync ``run()`` tests and the async ``arun()`` ones alike, without either having to
know the other exists.

**Windows.** TCP loopback only — no subprocess, no signals, no Unix sockets. Those are where the
Proactor loop actually differs; a ``127.0.0.1`` stream server behaves the same on Linux, macOS
and Windows (Constitution IV). Port ``0`` lets the OS pick, so parallel runs never collide.

**Test colour is forced by the entrypoint, not by taste.** Anything going through ``nr.run()``
must be a plain ``def`` test — ``run()`` refuses to nest inside a running loop. Only the
``arun()`` counterpart is ``@pytest.mark.asyncio`` (``asyncio_mode = "strict"``).
"""

import asyncio
import queue
import threading
from typing import Any, Dict, Iterator, Optional

import pytest

from nornir.core import Nornir
from nornir.core.configuration import Config
from nornir.core.inventory import Defaults, Groups, Host, Hosts, Inventory
from nornir.core.plugins.connections import ConnectionPluginRegister
from nornir.core.task import Result, Task
from nornir.plugins.runners import AsyncRunner

PAYLOAD = "hello"
HOSTS = ("echo1", "echo2")
# Generous: it only ever bounds a hang, it is never waited out on a healthy run.
TIMEOUT = 10


@pytest.fixture
def echo_port() -> Iterator[int]:
    """A line-oriented TCP echo server on 127.0.0.1, torn down at the end of the test."""
    ready: queue.Queue[int] = queue.Queue()
    loop = asyncio.new_event_loop()

    async def echo(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        try:
            while line := await reader.readline():
                writer.write(line)
                await writer.drain()
        except OSError:
            pass  # client vanished mid-exchange; a test double has nobody to report that to
        finally:
            writer.close()

    def serve() -> None:
        asyncio.set_event_loop(loop)
        server = loop.run_until_complete(asyncio.start_server(echo, "127.0.0.1", 0))
        ready.put(server.sockets[0].getsockname()[1])
        try:
            loop.run_forever()
        finally:
            server.close()
            loop.run_until_complete(server.wait_closed())

    thread = threading.Thread(target=serve, daemon=True)
    thread.start()
    port = ready.get(timeout=TIMEOUT)
    try:
        yield port
    finally:
        loop.call_soon_threadsafe(loop.stop)
        thread.join(timeout=TIMEOUT)
        loop.close()


@pytest.fixture(autouse=True)
def registered_connections() -> Iterator[None]:
    """
    Go through ``auto_register()`` rather than ``register()``: that is what reads the
    ``nornir.plugins.connections`` entry point out of ``pyproject.toml``, so these tests fail if
    the ``async_echo`` declaration is ever dropped.
    """
    ConnectionPluginRegister.deregister_all()
    ConnectionPluginRegister.auto_register()
    yield
    ConnectionPluginRegister.deregister_all()
    ConnectionPluginRegister.auto_register()


def make_nornir(port: int) -> Nornir:
    """A two-host inventory pointing at the echo server, with the async runner configured."""
    hosts = Hosts({name: Host(name=name, hostname="127.0.0.1", port=port) for name in HOSTS})
    return Nornir(
        inventory=Inventory(hosts=hosts, groups=Groups(), defaults=Defaults()),
        runner=AsyncRunner(),
    )


async def echo_task(task: Task) -> Result:
    conn = await task.host.aget_connection("async_echo", task.nornir.config)
    return Result(host=task.host, result=await conn.send(PAYLOAD))


class TestAsyncEcho:
    """T052 / quickstart Scenario 7."""

    def test_round_trip_over_a_real_socket(self, echo_port: int) -> None:
        nr = make_nornir(echo_port)

        result = nr.run(echo_task)

        assert not result.failed, result["echo1"][0].result
        assert {name: r[0].result for name, r in result.items()} == dict.fromkeys(HOSTS, PAYLOAD)
        # No manual cleanup anywhere above: run() closed them before its loop went away.
        assert all(host.connections == {} for host in nr.inventory.hosts.values())


class TestConnectionLifetime:
    """T056 / quickstart Scenario 8a and 8c, FR-015."""

    def test_two_sequential_runs_both_succeed(self, echo_port: int) -> None:
        """
        The defect this guards against: run #1 leaves a StreamWriter bound to a loop that
        asyncio.run then closes, and run #2 awaits on it and fails cross-loop.
        """
        nr = make_nornir(echo_port)
        host = nr.inventory.hosts["echo1"]

        assert not nr.run(echo_task).failed
        assert host.connections == {}

        second = nr.run(echo_task)

        assert not second.failed, second["echo1"][0].result
        assert second["echo1"][0].result == PAYLOAD
        assert host.connections == {}
        # The loop record goes with the connection, or dead loops accumulate for the process
        # lifetime even though the weakref means they are not kept alive.
        assert host._connection_loops == {}

    @pytest.mark.asyncio
    async def test_connection_is_reused_across_arun_calls(self, echo_port: int) -> None:
        """
        The counterpart: under arun() the caller owns the loop, so reuse across calls is the
        supported pattern and arun() must NOT close anything behind the caller's back.
        """
        nr = make_nornir(echo_port)
        host = nr.inventory.hosts["echo1"]

        assert not (await nr.arun(echo_task)).failed
        conn = host.connections["async_echo"]

        assert not (await nr.arun(echo_task)).failed
        assert host.connections["async_echo"] is conn

        await nr.aclose_connections()
        assert host.connections == {}


class ShoutConnection:
    """The second plugin's connection object — see :class:`AsyncShout`."""

    def __init__(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        self.reader = reader
        self.writer = writer

    async def shout(self, payload: str) -> str:
        self.writer.write(f"{payload}\n".encode())
        await self.writer.drain()
        return (await self.reader.readline()).decode().rstrip("\n").upper()


class AsyncShout:
    """
    A *second* async connection plugin, written by following ``nornir/plugins/connections/echo.py``
    and nothing else. It is deliberately not a subclass of :class:`AsyncEcho` and shares no code
    with it: subclassing would prove inheritance works, not that the file is a usable template.

    SECURITY: it inherits AsyncEcho's omissions on purpose — no authentication, no encryption. It
    is a toy inside a test module, pointed at a loopback echo server.
    """

    def __init__(self) -> None:
        self._connection: Optional[ShoutConnection] = None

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
        reader, writer = await asyncio.open_connection(hostname, port)
        self._connection = ShoutConnection(reader, writer)

    async def aclose(self) -> None:
        if self._connection is None:
            return

        writer = self._connection.writer
        self._connection = None
        writer.close()
        await writer.wait_closed()

    @property
    def connection(self) -> Any:
        return self._connection


class TestTemplateUsability:
    """T057 / SC-004: writing a new async plugin takes no change to nornir/core/."""

    def test_a_second_plugin_written_from_the_reference_just_works(self, echo_port: int) -> None:
        ConnectionPluginRegister.register("async_shout", AsyncShout)

        async def shout_task(task: Task) -> Result:
            conn = await task.host.aget_connection("async_shout", task.nornir.config)
            return Result(host=task.host, result=await conn.shout(PAYLOAD))

        nr = make_nornir(echo_port)
        result = nr.run(shout_task)

        assert not result.failed, result["echo1"][0].result
        assert result["echo1"][0].result == PAYLOAD.upper()
        # Registered through the same public register, opened through the same Host method and
        # closed by the same runner cleanup as async_echo. Nothing in nornir/core/ was told this
        # class exists, and nothing in nornir/core/ had to change for it to work.
        assert all(host.connections == {} for host in nr.inventory.hosts.values())
