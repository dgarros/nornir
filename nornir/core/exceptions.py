from typing import TYPE_CHECKING, Any, Callable, Dict, Optional

if TYPE_CHECKING:
    from nornir.core.connection import Connection
    from nornir.core.result import AggregatedResult, MultiResult, Result
    from nornir.core.tasks import Task


class ConnectionException(Exception):
    """
    Superclass for all the Connection* Exceptions
    """

    def __init__(self, connection: "Connection") -> None:
        self.connection = connection


class ConnectionAlreadyOpen(ConnectionException):
    """
    Raised when opening an already opened connection
    """


class ConnectionNotOpen(ConnectionException):
    """
    Raised when trying to close a connection that isn't open
    """


class ConnectionNotAsync(ConnectionException):
    """
    Raised when a connection is requested asynchronously but the registered plugin only
    implements the synchronous
    :obj:`nornir.core.plugins.connections.ConnectionPlugin` protocol.
    """

    # The message lives in __str__ rather than being passed to Exception.__init__: this family's
    # constructor signature is fixed by ConnectionException, and BaseException.__new__ has already
    # set args to (connection,), which every existing Connection* exception relies on.
    def __str__(self) -> str:
        return (
            f"Connection {self.connection!r} is synchronous: its plugin does not implement "
            f"'aopen'. Use host.get_connection({self.connection!r}, ...) for this plugin, or "
            f"implement the AsyncConnectionPlugin protocol (aopen/aclose) on it."
        )


class ConnectionNotSync(ConnectionException):
    """
    Raised when a connection is requested synchronously but the registered plugin only
    implements the asynchronous
    :obj:`nornir.core.plugins.connections.AsyncConnectionPlugin` protocol.

    The mirror image of :obj:`ConnectionNotAsync`.
    """

    # See ConnectionNotAsync for why the message is built in __str__ rather than passed up.
    def __str__(self) -> str:
        return (
            f"Connection {self.connection!r} is asynchronous: its plugin does not implement "
            f"'open'/'close'. Use 'await host.aget_connection({self.connection!r}, ...)' and "
            f"'await host.aclose_connection({self.connection!r})' for this plugin, from an async "
            f"task run by an async runner."
        )


class ConnectionLoopMismatchError(ConnectionException):
    """
    Raised when a cached async connection is reached from a different event loop than the one it
    was opened under. Awaiting it here would drive its transport from the wrong loop and hang or
    fail with an opaque ``RuntimeError``.
    """

    def __init__(self, connection: "Connection", host: Optional[str] = None) -> None:
        super().__init__(connection)
        self.host = host

    def __str__(self) -> str:
        where = f"Host {self.host!r}: " if self.host is not None else ""
        return (
            f"{where}connection {self.connection!r} was opened under a different event loop and "
            f"cannot be reused from this one. nr.run() creates and closes a loop per call; to "
            f"reuse connections across calls, drive them from a single loop you own with "
            f"'await nr.arun(...)'. To discard the stale connection instead, "
            f"'await host.aclose_connection({self.connection!r})' — from the loop that owns it "
            f"if that loop is still running. Reopening without closing first raises "
            f"ConnectionAlreadyOpen, so closing is not optional."
        )


class PluginAlreadyRegistered(Exception):
    """
    Raised when trying to register an already registered plugin
    """


class PluginNotRegistered(Exception):
    """
    Raised when trying to access a plugin that is not registered
    """


class NornirExecutionError(Exception):
    """
    Raised by nornir when any of the tasks managed by :meth:`nornir.core.Nornir.run`
    when any of the tasks fail.
    """

    def __init__(self, result: "AggregatedResult") -> None:
        self.result = result

    @property
    def failed_hosts(self) -> Dict[str, "MultiResult"]:
        """
        Hosts that failed to complete the task
        """
        return {k: v for k, v in self.result.items() if v.failed}

    def __str__(self) -> str:
        text = "\n"
        for k, r in self.result.items():
            text += "{}\n".format("#" * 40)
            if r.failed:
                text += "# {} (failed)\n".format(k)
            else:
                text += "# {} (succeeded)\n".format(k)
            text += "{}\n".format("#" * 40)
            for sub_r in r:
                text += "**** {}\n".format(sub_r.name)
                text += "{}\n".format(sub_r)
        return text


class NornirSubTaskError(Exception):
    """
    Raised by nornir when a sub task managed by :meth:`nornir.core.Task.run` has failed
    """

    def __init__(self, task: "Task", result: "Result") -> None:
        self.task = task
        self.result = result

    def __str__(self) -> str:
        return "Subtask: {} (failed)\n".format(self.task)


class NornirNoValidInventoryError(Exception):
    """
    Raised by nornir when :meth:`nornir.plugins.inventory.parse` fails to load any valid inventory
    """


class ConflictingConfigurationWarning(UserWarning):
    pass


class NornirAsyncError(Exception):
    """
    Superclass for all the exceptions raised by nornir's async support.
    """


class RunnerInEventLoopError(NornirAsyncError):
    """
    Raised when the synchronous :meth:`nornir.core.Nornir.run` entry point is called from
    inside an already running event loop, where it cannot drive a loop of its own.
    """

    def __init__(self, runner: Any) -> None:
        super().__init__(
            f"nr.run() cannot be called from inside a running event loop because "
            f"{type(runner).__name__} drives its own loop. Use 'await nr.arun(...)' instead."
        )


class SyncTaskOnAsyncRunnerError(NornirAsyncError):
    """
    Raised when a regular ``def`` task is submitted to an async runner.
    """

    def __init__(self, task: Callable[..., Any], runner: Any) -> None:
        task_name = getattr(task, "__name__", repr(task))
        super().__init__(
            f"Task '{task_name}' is a regular function but {type(runner).__name__} only runs "
            f"'async def' tasks. Define '{task_name}' with 'async def', or run it with a "
            f"synchronous runner such as ThreadedRunner."
        )


class AsyncTaskOnSyncRunnerError(NornirAsyncError):
    """
    Raised when an ``async def`` task is run by a synchronous runner, which would otherwise
    return an un-awaited coroutine object as the task's result.
    """

    def __init__(self, task: Callable[..., Any]) -> None:
        task_name = getattr(task, "__name__", repr(task))
        super().__init__(
            f"Task '{task_name}' is an 'async def' coroutine function but it was run by a "
            f"synchronous runner, which cannot await it. Run it with an async runner, e.g. "
            f"nr.with_runner(AsyncRunner()).run({task_name}), or define '{task_name}' "
            f"with 'def' instead."
        )


class RunnerNotAsyncError(NornirAsyncError):
    """
    Raised when :meth:`nornir.core.Nornir.arun` is called while the configured runner is a
    synchronous one.
    """

    def __init__(self, runner: Any) -> None:
        super().__init__(
            f"nr.arun() requires an async runner but the configured runner is "
            f"{type(runner).__name__}, which is synchronous. Call "
            f"nr.with_runner(AsyncRunner()) before arun(), or use nr.run() instead."
        )
