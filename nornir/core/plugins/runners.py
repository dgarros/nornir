from typing import Any, List, Protocol, Type

from nornir.core.inventory import Host
from nornir.core.plugins.register import PluginRegister
from nornir.core.task import AggregatedResult, Task

RUNNERS_PLUGIN_PATH = "nornir.plugins.runners"


class RunnerPlugin(Protocol):
    def __init__(self, *args: Any, **kwargs: Any) -> None:
        """
        This method configures the plugin
        """
        raise NotImplementedError("needs to be implemented by the plugin")

    def run(self, task: Task, hosts: List[Host]) -> AggregatedResult:
        """
        This method runs the given task over all the hosts
        """
        raise NotImplementedError("needs to be implemented by the plugin")


class AsyncRunnerPlugin(Protocol):
    """
    Structural superset of :class:`RunnerPlugin`: anything satisfying this protocol is also a
    valid ``RunnerPlugin``, which is why ``Nornir._runner`` needs no retyping.
    """

    def __init__(self, *args: Any, **kwargs: Any) -> None:
        """
        This method configures the plugin
        """
        raise NotImplementedError("needs to be implemented by the plugin")

    def run(self, task: Task, hosts: List[Host]) -> AggregatedResult:
        """
        Synchronous entrypoint. It owns an event loop, so it must raise
        :obj:`nornir.core.exceptions.RunnerInEventLoopError` when one is already running.
        """
        raise NotImplementedError("needs to be implemented by the plugin")

    async def arun(self, task: Task, hosts: List[Host]) -> AggregatedResult:
        """
        Asynchronous entrypoint. It assumes a running loop owned by its caller.
        """
        raise NotImplementedError("needs to be implemented by the plugin")


RunnersPluginRegister: PluginRegister[Type[RunnerPlugin]] = PluginRegister(RUNNERS_PLUGIN_PATH)
