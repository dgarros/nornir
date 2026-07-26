from typing import TYPE_CHECKING, Any, Callable, Dict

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
