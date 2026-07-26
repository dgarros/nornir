from dataclasses import dataclass
from typing import TYPE_CHECKING, Any, Callable, Dict, List, Optional, Tuple, Type

if TYPE_CHECKING:
    from nornir.core.connection import Connection

    # These three actually live in nornir.core.task, not in a nornir.core.result module — the
    # import resolves to Any today only because mypy is configured with ignore_missing_imports.
    # Correcting it surfaces two pre-existing annotation errors in nornir/core/task.py
    # (MultiResult passed where Result / AggregatedResult is declared, the second of which makes
    # MultiResult.raise_on_error's exception unprintable), so it is left for its own change rather
    # than smuggled into this feature. The Task import below was broken the same way and had to be
    # fixed here: nornir/core/tasks.py now exists and does not define Task.
    from nornir.core.result import AggregatedResult, MultiResult, Result
    from nornir.core.task import Task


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

    ``library_task`` switches the message to the form a :meth:`nornir.core.Nornir.run_task` caller
    can act on. The callable that trips the guard on that path is nornir's own private wrapper, so
    the default message would name a function the caller has never heard of and tell them to
    rewrite it — un-followable advice for someone whose actual mistake was the entry point
    (SC-012). ``task`` and ``runner`` still describe what happened; only the wording changes.
    """

    def __init__(
        self, task: Callable[..., Any], runner: Any, *, library_task: Optional[str] = None
    ) -> None:
        if library_task is not None:
            super().__init__(
                f"Task {library_task!r} was dispatched by nr.run_task(), which always builds a "
                f"synchronous per-host task, but {type(runner).__name__} only runs 'async def' "
                f"tasks. Use 'await nr.arun_task({library_task!r}, ...)' from inside a running "
                f"event loop, or run it with a synchronous runner such as ThreadedRunner."
            )
            return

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


def _colour(is_async: bool) -> str:
    """Render a colour for display. Colour is stored as a bool and only ever *shown* as a word."""
    return "async" if is_async else "sync"


class TaskLibraryError(Exception):
    """
    Superclass for all the exceptions raised by nornir's task library.
    """


class NoImplementationRegistered(TaskLibraryError):
    """
    Raised when no implementation of a task is registered for a host's ``(platform, connection)``
    pair in **either** colour.

    Distinct from :obj:`ImplementationColourMismatch` **by class**, so the two coverage gaps can be
    told apart without matching message text.
    """

    def __init__(
        self,
        host: str,
        task: str,
        platform: Optional[str],
        connection: str,
        registered: Optional[List[Tuple[str, str, bool]]] = None,
    ) -> None:
        self.host = host
        self.task = task
        self.platform = platform
        self.connection = connection
        # (platform, connection, is_async) triples registered for this task name, so the message
        # can answer "what *is* available?" at the moment of confusion.
        self.registered = registered or []
        super().__init__(self._message())

    def _message(self) -> str:
        if self.platform is None:
            return (
                f"Host {self.host!r}: no 'platform' is set, so no implementation of task "
                f"{self.task!r} can be resolved for it. Set 'platform' on the host, on one of its "
                f"groups, or in the inventory defaults."
            )
        if self.registered:
            available = ", ".join(
                f"({platform!r}, {connection!r}, {_colour(is_async)})"
                for platform, connection, is_async in self.registered
            )
            hint = f"Registered for task {self.task!r}: {available}."
        else:
            hint = f"Nothing at all is registered for task {self.task!r}."
        return (
            f"Host {self.host!r}: no implementation of task {self.task!r} is registered for "
            f"platform {self.platform!r} and connection {self.connection!r}, in either colour. "
            f"{hint} Install an implementation package that provides it, or register your own "
            f"with @implements({self.task!r}, platform={self.platform!r}, "
            f"connection={self.connection!r})."
        )


class ImplementationColourMismatch(TaskLibraryError, NornirAsyncError):
    """
    Raised when an implementation of a task *is* registered for a host's
    ``(platform, connection)`` pair, but only in the colour that was not asked for.

    Inherits from :obj:`NornirAsyncError` as well as :obj:`TaskLibraryError`, so
    ``except NornirAsyncError`` catches every colour-related problem in one place.
    """

    def __init__(
        self,
        host: str,
        task: str,
        platform: Optional[str],
        connection: str,
        needed_is_async: bool,
    ) -> None:
        self.host = host
        self.task = task
        self.platform = platform
        self.connection = connection
        # One bool, not two colours: the available colour is by definition the other one, so the
        # two words in the message cannot contradict each other.
        self.needed_is_async = needed_is_async
        super().__init__(self._message())

    @property
    def needed_colour(self) -> str:
        return _colour(self.needed_is_async)

    @property
    def available_colour(self) -> str:
        return _colour(not self.needed_is_async)

    def _message(self) -> str:
        # The two corrective actions are both spelled out (FR-011, SC-005): the run that produced
        # this had the wrong entry point *or* the wrong package installed, and which one is a
        # judgement only the reader can make. The install action names the pair again so it is
        # followable on its own, without re-reading the first half of the sentence.
        used, other = (
            ("await nr.arun_task(...)", "nr.run_task(...)")
            if self.needed_is_async
            else ("nr.run_task(...)", "await nr.arun_task(...)")
        )
        return (
            f"Host {self.host!r}: task {self.task!r} is registered for platform "
            f"{self.platform!r} and connection {self.connection!r} in the "
            f"{self.available_colour} colour only, but '{used}' requires the "
            f"{self.needed_colour} colour. Either run it "
            f"through the other entry point, '{other}', or install an implementation of "
            f"task {self.task!r} that is {self.needed_colour} for "
            f"(platform={self.platform!r}, connection={self.connection!r})."
        )


class NoConnectionForHost(TaskLibraryError):
    """
    Raised when a host has no connection to run a library task through: neither a run-level
    ``connection`` argument nor an inherited ``preferred_connection``.
    """

    def __init__(self, host: str) -> None:
        self.host = host
        super().__init__(
            f"Host {host!r}: no connection to run the task through. Neither a run-level "
            f"'connection' argument was given nor a 'preferred_connection' found on the host, its "
            f"groups or the inventory defaults. Pass connection='...' to the run, or set "
            f"'preferred_connection' in the inventory."
        )


class TaskOutputValidationError(TaskLibraryError):
    """
    Raised when an implementation returns something that is not an instance of its contract's
    ``output_model``.
    """

    def __init__(self, host: str, task: str, expected: "Type[Any]", received: "Type[Any]") -> None:
        self.host = host
        self.task = task
        self.expected = expected
        self.received = received
        # The received *type*, never the received *value*: an implementation is free to put device
        # output in its return value, and this message lands in logs.
        super().__init__(
            f"Host {host!r}: implementation of task {task!r} returned "
            f"{received.__name__!r} but its contract declares output_model "
            f"{expected.__name__!r}. The implementation must return an instance of "
            f"{expected.__name__!r}."
        )


@dataclass(frozen=True)
class CoverageGap:
    """
    Why one host is not covered by a task, as carried by :obj:`TaskCoverageError`.

    ``kind`` is a plain ``str`` with three documented values — ``"not_registered"``,
    ``"wrong_colour"``, ``"no_connection"`` — rather than an enum: it is data on an exception that
    a caller reads and prints, and an enum would add a public type for three constants.
    """

    host: str
    platform: Optional[str]
    connection: Optional[str]
    kind: str
    available_colour: Optional[str] = None


class TaskCoverageError(TaskLibraryError):
    """
    Raised by the ``on_missing="fail_run"`` preflight when one or more selected hosts have no
    usable implementation. No device is contacted.
    """

    def __init__(self, uncovered: Dict[str, CoverageGap]) -> None:
        self.uncovered = uncovered
        super().__init__(self._message())

    def _message(self) -> str:
        reasons = ", ".join(
            f"{name} ({gap.kind})"
            if gap.available_colour is None
            else f"{name} ({gap.kind}: only {gap.available_colour} is registered)"
            for name, gap in self.uncovered.items()
        )
        return (
            f"{len(self.uncovered)} host(s) have no usable implementation of this task, so the "
            f"run was aborted before any device was contacted: {reasons}. Register or install the "
            f"missing implementations, or pass on_missing='skip' to let the uncovered hosts fail "
            f"individually."
        )
