"""
Reference implementation of an **asynchronous** connection plugin.

.. danger::

   **This is a protocol reference, not a transport.** ``AsyncEcho`` opens a plain TCP socket to a
   loopback echo server and writes bytes at it. It performs **no authentication** and **no
   encryption**: the ``username`` and ``password`` it is handed are ignored, nothing about the
   peer is verified, and every byte travels in clear text. **It must not be used against real
   devices.**

It exists for exactly two reasons:

1. **FR-006** — core ships one worked example of
   :class:`nornir.core.plugins.connections.AsyncConnectionPlugin`, so the contract is
   demonstrated and not only described.
2. **SC-004** — a plugin author copies this file's *shape* when writing a real async plugin.

Because of (2), every place this module skips a trust boundary says so out loud. If you are
copying this file, the ``SECURITY:`` comments below mark what you must add, not what you may
delete.

**Why stdlib sockets and not asyncssh/httpx.** Either would be a new runtime dependency, which
FR-007 and Constitution principle II forbid for core. ``asyncio.open_connection`` is stdlib and
still exercises real non-blocking socket I/O, so the whole path (connect → send → receive →
close) is proven rather than mocked. Real transports — SSH, NETCONF, gNMI, HTTP — belong in
external plugin packages. See research.md D8.
"""

import asyncio
from typing import Any, Dict, Optional

from nornir.core.configuration import Config


class EchoConnection:
    """
    What :attr:`AsyncEcho.connection` hands back — the counterpart of the netmiko / scrapli /
    httpx client object a real plugin exposes. Line oriented: it writes one newline-terminated
    payload and reads the echoed line back.
    """

    def __init__(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        self.reader = reader
        self.writer = writer

    async def send(self, payload: str) -> str:
        """Send one line and return the echoed line, stripped of its terminator."""
        self.writer.write(f"{payload}\n".encode())
        await self.writer.drain()
        return (await self.reader.readline()).decode().rstrip("\n")


class AsyncEcho:
    """
    Reference :class:`~nornir.core.plugins.connections.AsyncConnectionPlugin`, registered as
    ``async_echo``. Read the module docstring before copying it: this is a protocol reference
    with no authentication and no encryption, not a usable transport.
    """

    def __init__(self) -> None:
        self._connection: Optional[EchoConnection] = None

    async def aopen(
        self,
        hostname: Optional[str],
        # SECURITY: ignored, on purpose and visibly. A real plugin authenticates with this
        # after the socket is up, and refuses the connection when the peer rejects it.
        username: Optional[str],
        # SECURITY: ignored, on purpose and visibly. A real plugin passes this to its
        # transport's authentication handshake and never logs it.
        password: Optional[str],
        port: Optional[int],
        platform: Optional[str],
        extras: Optional[Dict[str, Any]] = None,
        configuration: Optional[Config] = None,
    ) -> None:
        """
        Open a TCP connection to ``hostname:port``.

        ``platform``, ``extras`` and ``configuration`` are accepted and ignored: the parameter
        list is fixed by the protocol so that
        :meth:`nornir.core.inventory.Host.aopen_connection` can resolve inventory precedence
        colour-blind, and an echo server has nothing to do with any of them.
        """
        reader, writer = await asyncio.open_connection(hostname, port)
        # SECURITY: a real plugin's authentication handshake goes here, using the credentials
        # ignored above, and raises if it does not succeed. AsyncEcho has no handshake at all —
        # whoever answers on that socket is trusted unconditionally, which is precisely why this
        # plugin is only ever pointed at a loopback echo server in the test suite.
        self._connection = EchoConnection(reader, writer)

    async def aclose(self) -> None:
        """
        Close the connection. Idempotent, because
        :meth:`nornir.plugins.runners.AsyncRunner.run` closes async connections before tearing
        its loop down and a user may reasonably have closed this one already.
        """
        if self._connection is None:
            return

        writer = self._connection.writer
        # Dropped before the await so a failing wait_closed() cannot leave a half-closed
        # connection looking open.
        self._connection = None
        writer.close()
        await writer.wait_closed()

    @property
    def connection(self) -> Any:
        return self._connection
