import inspect
import logging
import traceback
from typing import TYPE_CHECKING, Any, Callable, Dict, List, Optional, Union, cast

from nornir.core.exceptions import (
    AsyncTaskOnSyncRunnerError,
    NornirExecutionError,
    NornirSubTaskError,
    SyncTaskOnAsyncRunnerError,
)

if TYPE_CHECKING:
    from nornir.core import Nornir
    from nornir.core.inventory import Host
    from nornir.core.processor import Processors


logger = logging.getLogger(__name__)
DEFAULT_SEVERITY_LEVEL = logging.INFO


def is_async_task(fn: Callable[..., Any]) -> bool:
    """
    Returns ``True`` if ``fn`` is a coroutine function.

    Tasks may be plain functions, ``functools.partial`` objects (both handled directly by
    :func:`inspect.iscoroutinefunction`) or arbitrary callable instances, hence the
    ``__call__`` arm — ``Task`` accepts any ``Callable``, not only functions.
    """
    return inspect.iscoroutinefunction(fn) or inspect.iscoroutinefunction(type(fn).__call__)


class Task:
    """
    A task is basically a wrapper around a function that has to be run against multiple devices.
    You won't probably have to deal with this class yourself as
    :meth:`nornir.core.Nornir.run` will create it automatically.

    Arguments:
        task (callable): function or callable we will be calling
        name (``string``): name of task, defaults to ``task.__name__``
        severity_level (logging.LEVEL): Severity level associated to the task
        **kwargs: Parameters that will be passed to the ``task``

    Attributes:
        task (callable): function or callable we will be calling
        name (``string``): name of task, defaults to ``task.__name__``
        params: Parameters that will be passed to the ``task``.
        self.results (:obj:`nornir.core.task.MultiResult`): Intermediate results
        host (:obj:`nornir.core.inventory.Host`): Host we are operating with. Populated right
          before calling the ``task``
        nornir(:obj:`nornir.core.Nornir`): Populated right before calling
          the ``task``
        severity_level (logging.LEVEL): Severity level associated to the task
    """

    def __init__(
        self,
        task: Callable[..., Any],
        nornir: "Nornir",
        global_dry_run: bool,
        processors: "Processors",
        name: Optional[str] = None,
        severity_level: int = DEFAULT_SEVERITY_LEVEL,
        parent_task: Optional["Task"] = None,
        **kwargs: str,
    ) -> None:
        self.task = task
        self.nornir = nornir
        self.name = name or task.__name__
        self.global_dry_run = global_dry_run
        self.parent_task = parent_task
        self.params = kwargs
        self.results = MultiResult(self.name)
        self.severity_level = severity_level
        self.processors = processors

    def copy(self) -> "Task":
        return Task(
            self.task,
            self.nornir,
            self.global_dry_run,
            self.processors,
            self.name,
            self.severity_level,
            self.parent_task,
            **self.params,
        )

    def __repr__(self) -> str:
        return self.name

    def _start_before(self, host: "Host") -> None:
        """Bind the host and dispatch the ``started`` processor hook."""
        self.host = host

        if self.parent_task is not None:
            self.processors.subtask_instance_started(self, host)
        else:
            self.processors.task_instance_started(self, host)

    def _start_result(self, r: Any, host: "Host") -> "Result":
        """Normalize whatever the task function returned into a ``Result``."""
        if not isinstance(r, Result):
            return Result(host=host, result=r)
        return r

    def _start_exception(self, e: Exception, host: "Host") -> "Result":
        """Log the traceback and turn an exception raised by the task into a failed ``Result``."""
        tb = traceback.format_exc()
        logger.error(
            "Host %r: task %r failed with traceback:\n%s",
            self.host.name,
            self.name,
            tb,
        )
        if isinstance(e, NornirSubTaskError):
            return Result(host, exception=e, result=str(e), failed=True)
        return Result(host, exception=e, result=tb, failed=True)

    def _start_after(self, r: "Result", host: "Host") -> "MultiResult":
        """Name the result, default its severity, record it and dispatch the ``completed`` hook."""
        r.name = self.name

        if r.severity_level == DEFAULT_SEVERITY_LEVEL:
            if r.failed:
                r.severity_level = logging.ERROR
            else:
                r.severity_level = self.severity_level

        self.results.insert(0, r)

        if self.parent_task is not None:
            self.processors.subtask_instance_completed(self, host, self.results)
        else:
            self.processors.task_instance_completed(self, host, self.results)
        return self.results

    def start(self, host: "Host") -> "MultiResult":
        """
        Run the task for the given host.

        Arguments:
            host (:obj:`nornir.core.inventory.Host`): Host we are operating with. Populated right
              before calling the ``task``
            nornir(:obj:`nornir.core.Nornir`): Populated right before calling
              the ``task``

        Returns:
            host (:obj:`nornir.core.task.MultiResult`): Results of the task and its subtasks
        """
        self._start_before(host)
        try:
            logger.debug("Host %r: running task %r", self.host.name, self.name)
            r = self.task(self, **self.params)
        except Exception as e:
            r = self._start_exception(e, host)
        else:
            if inspect.isawaitable(r):
                # An 'async def' task reaching a synchronous runner used to be wrapped as
                # Result(result=<coroutine object ...>): the run reported success with a
                # meaningless result, and Python emitted a bare "coroutine was never
                # awaited" RuntimeWarning at some unrelated point later. Close the coroutine
                # so that warning never fires, then raise.
                #
                # This is the only behavioural change to the synchronous path in this
                # feature. The sole affected input is one that was already broken, so
                # nothing that previously worked is touched.
                #
                # Raised here and not inside the try above on purpose: this is the caller's
                # mistake, not the device's, so it must propagate out of nr.run() rather
                # than be recorded as a failed Result on every host in turn.
                #
                # The variable is named 'r' rather than something more descriptive because
                # the assignment's source text appears verbatim in a failed task's traceback,
                # which docs/tutorial notebooks store as expected output. Renaming it breaks
                # `make nbval`. See docs/nbval_sanitize.cfg.
                if inspect.iscoroutine(r):
                    r.close()
                raise AsyncTaskOnSyncRunnerError(self.task)
            r = self._start_result(r, host)
        return self._start_after(r, host)

    async def astart(self, host: "Host") -> "MultiResult":
        """
        Async counterpart of :meth:`start`: awaits the task function instead of calling it.
        Identical in every other respect — it shares the very same helpers.

        Arguments:
            host (:obj:`nornir.core.inventory.Host`): Host we are operating with. Populated right
              before calling the ``task``

        Returns:
            host (:obj:`nornir.core.task.MultiResult`): Results of the task and its subtasks
        """
        self._start_before(host)
        try:
            logger.debug("Host %r: running task %r", self.host.name, self.name)
            r = self._start_result(await self.task(self, **self.params), host)
        except Exception as e:
            r = self._start_exception(e, host)
        return self._start_after(r, host)

    def _run_before(self, task: Callable[..., Any], kwargs: Dict[str, Any]) -> "Task":
        """Build the subtask, inheriting this task's severity level and parentage."""
        if not self.host:
            msg = (
                "You have to call this after setting host and nornir attributes. ",
                "You probably called this from outside a nested task",
            )
            raise Exception(msg)

        if "severity_level" not in kwargs:
            kwargs["severity_level"] = self.severity_level

        return Task(
            task,
            self.nornir,
            global_dry_run=self.global_dry_run,
            processors=self.processors,
            parent_task=self,
            **kwargs,
        )

    def _run_after(self, run_task: "Task", r: "MultiResult") -> "MultiResult":
        """Record the subtask's result and stop the grouped task if it failed."""
        self.results.append(r[0] if len(r) == 1 else cast("Result", r))

        if r.failed:
            # Without this we will keep running the grouped task
            raise NornirSubTaskError(task=run_task, result=r)

        return r

    def run(self, task: Callable[..., Any], **kwargs: Any) -> "MultiResult":
        """
        This is a utility method to call a task from within a task. For instance:

            def grouped_tasks(task):
                task.run(my_first_task)
                task.run(my_second_task)

            nornir.run(grouped_tasks)

        This method will ensure the subtask is run only for the host in the current thread.
        """
        run_task = self._run_before(task, kwargs)
        return self._run_after(run_task, run_task.start(self.host))

    async def arun(self, task: Callable[..., Any], **kwargs: Any) -> "MultiResult":
        """
        Async counterpart of :meth:`run`: call an async subtask from within an async task.

            async def grouped_tasks(task):
                await task.arun(my_first_task)
                await task.arun(my_second_task)

            nornir.with_runner(AsyncRunner()).run(grouped_tasks)

        Raises :obj:`nornir.core.exceptions.NornirSubTaskError` if the subtask failed, exactly
        as :meth:`run` does, and
        :obj:`nornir.core.exceptions.SyncTaskOnAsyncRunnerError` if ``task`` is a plain ``def``.
        """
        # The mirror of the awaitable check in start(): awaiting a plain function's return value
        # gives "object Result can't be used in 'await' expression", which names neither the
        # subtask nor the fix. Checked before the subtask is built so no processor hook fires
        # for a subtask that never runs.
        if not is_async_task(task):
            raise SyncTaskOnAsyncRunnerError(task, self.nornir.runner)

        run_task = self._run_before(task, kwargs)
        return self._run_after(run_task, await run_task.astart(self.host))

    def is_dry_run(self, override: Optional[bool] = None) -> bool:
        """
        Returns whether current task is a dry_run or not.
        """
        return override if override is not None else self.global_dry_run


class Result:
    """
    Result of running individual tasks.

    Arguments:
        changed (bool): ``True`` if the task is changing the system
        diff (obj): Diff between state of the system before/after running this task
        result (obj): Result of the task execution, see task's documentation for details
        host (:obj:`nornir.core.inventory.Host`): Reference to the host that lead to this result
        failed (bool): Whether the execution failed or not
        severity_level (logging.LEVEL): Severity level associated to the result of the excecution
        exception (Exception): uncaught exception thrown during the exection of the task (if any)

    Attributes:
        changed (bool): ``True`` if the task is changing the system
        diff (obj): Diff between state of the system before/after running this task
        result (obj): Result of the task execution, see task's documentation for details
        host (:obj:`nornir.core.inventory.Host`): Reference to the host that lead ot this result
        failed (bool): Whether the execution failed or not
        severity_level (logging.LEVEL): Severity level associated to the result of the excecution
        exception (Exception): uncaught exception thrown during the exection of the task (if any)
    """

    def __init__(
        self,
        host: Union["Host", None],
        result: Any = None,
        changed: bool = False,
        diff: str = "",
        failed: bool = False,
        exception: Optional[BaseException] = None,
        severity_level: int = DEFAULT_SEVERITY_LEVEL,
        **kwargs: Any,
    ) -> None:
        self.result = result
        self.host = host
        self.changed = changed
        self.diff = diff
        self.failed = failed
        self.exception = exception
        self.name: Optional[str] = None
        self.severity_level = severity_level

        self.stdout: Optional[str] = None
        self.stderr: Optional[str] = None

        for k, v in kwargs.items():
            setattr(self, k, v)

    def __repr__(self) -> str:
        return '{}: "{}"'.format(self.__class__.__name__, self.name)

    def __str__(self) -> str:
        if self.exception:
            return str(self.exception)

        return str(self.result)


class MultiResult(List[Result]):
    """
    It is basically is a list-like object that gives you access to the results of all subtasks for
    a particular device/task.
    """

    def __init__(self, name: str) -> None:
        self.name = name

    def __getattr__(self, name: str) -> Any:

        # without this pickling breaks
        if name in ["__getstate__", "__setstate__"]:
            return super().__getattribute__(name)

        return getattr(self[0], name)

    def __repr__(self) -> str:
        return "{}: {}".format(self.__class__.__name__, super().__repr__())

    @property
    def failed(self) -> bool:
        """If ``True`` at least a task failed."""
        return any(h.failed for h in self)

    @property
    def changed(self) -> bool:
        """If ``True`` at least a task changed the system."""
        return any(h.changed for h in self)

    def raise_on_error(self) -> None:
        """
        Raises:
            :obj:`nornir.core.exceptions.NornirExecutionError`: When at least a task failed
        """
        if self.failed:
            raise NornirExecutionError(self)


class AggregatedResult(Dict[str, MultiResult]):
    """
    It basically is a dict-like object that aggregates the results for all devices.
    You can access each individual result by doing ``my_aggr_result["hostname_of_device"]``.
    """

    def __init__(self, name: str, **kwargs: MultiResult) -> None:
        self.name = name
        super().__init__(**kwargs)

    def __repr__(self) -> str:
        return "{} ({}): {}".format(self.__class__.__name__, self.name, super().__repr__())

    @property
    def failed(self) -> bool:
        """If ``True`` at least a host failed."""
        return any(h.failed for h in self.values())

    @property
    def failed_hosts(self) -> Dict[str, "MultiResult"]:
        """Hosts that failed during the execution of the task."""
        return {h: r for h, r in self.items() if r.failed}

    def raise_on_error(self) -> None:
        """
        Raises:
            :obj:`nornir.core.exceptions.NornirExecutionError`: When at least a task failed
        """
        if self.failed:
            raise NornirExecutionError(self)
