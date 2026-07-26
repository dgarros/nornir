"""
Connection plugin contracts.

Two **sibling** protocols live here: :class:`ConnectionPlugin` for synchronous plugins and
:class:`AsyncConnectionPlugin` for asynchronous ones. A plugin may implement either or both, and
both register through the *same* :data:`ConnectionPluginRegister` — the existing
``nornir.plugins.connections`` entry-point group. There is one registry and one config surface;
nothing changes for users selecting a connection by name.

**Why `aopen`/`aclose` are not optional members of `ConnectionPlugin`.** ``typing.Protocol`` has no
notion of an optional member. Adding ``aopen``/``aclose`` to :class:`ConnectionPlugin` would make
them *required* for structural conformance, so every existing third-party synchronous plugin
(netmiko, napalm, scrapli, ...) would stop satisfying it under mypy. Giving them a default body
that raises ``NotImplementedError`` does not help — mypy still requires the member to be present on
the implementor. Constitution principle VI spells out why that is worse than it looks: these
contracts are satisfied *structurally*, so a change breaks every conforming plugin at once with no
inheritance error to catch it. A sibling protocol keeps the async members opt-in, which is what
"optional" has to mean for a Protocol. See research.md D7.

:class:`ConnectionPlugin` below is therefore left byte-for-byte unchanged.
"""

from typing import Any, Dict, Optional, Protocol, Type, Union

from nornir.core.configuration import Config
from nornir.core.plugins.register import PluginRegister

CONNECTIONS_PLUGIN_PATH = "nornir.plugins.connections"


class ConnectionPlugin(Protocol):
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
        """
        Connect to the device and populate the attribute :attr:`connection` with
        the underlying connection
        """

    def close(self) -> None:
        """Close the connection with the device"""

    @property
    def connection(self) -> Any:
        """
        Established connection
        """


class AsyncConnectionPlugin(Protocol):
    """
    Asynchronous counterpart of :class:`ConnectionPlugin`. Opt-in: a plugin that does not
    implement it stays a perfectly valid :class:`ConnectionPlugin`.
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
        """
        Connect to the device and populate the attribute :attr:`connection` with
        the underlying connection.

        The parameter list is identical to :meth:`ConnectionPlugin.open`, in the same order, so
        :meth:`nornir.core.inventory.Host.aopen_connection` reuses the inventory-resolution code
        path verbatim. It MUST NOT block the event loop.
        """

    async def aclose(self) -> None:
        """Close the connection with the device"""

    @property
    def connection(self) -> Any:
        """
        Established connection
        """


# One registry for both protocols. The type parameter is a union rather than
# ``Type[ConnectionPlugin]`` so that an async-only plugin can be registered without a mypy error —
# "a plugin may implement one protocol or both" is only true if registration accepts both.
ConnectionPluginRegister: PluginRegister[Type[Union[ConnectionPlugin, AsyncConnectionPlugin]]] = (
    PluginRegister(CONNECTIONS_PLUGIN_PATH)
)
