import logging
import types
from typing import Any, Callable, Dict, Generator, List, Optional, Type, Union, cast

from nornir.core.configuration import Config
from nornir.core.exceptions import (
    ImplementationColourMismatch,
    NoConnectionForHost,
    NoImplementationRegistered,
    PluginNotRegistered,
    RunnerNotAsyncError,
    TaskOutputValidationError,
    _colour,
)
from nornir.core.inventory import Host, Inventory
from nornir.core.plugins.runners import AsyncRunnerPlugin, RunnerPlugin
from nornir.core.plugins.tasks import TaskPluginRegister
from nornir.core.processor import Processor, Processors
from nornir.core.state import GlobalState
from nornir.core.task import AggregatedResult, Task
from nornir.core.tasks import InputT, OutputT, TaskDefinition

logger = logging.getLogger(__name__)

ON_MISSING_VALUES = ("skip", "fail_run")


def close_connections_task(task: Task) -> None:
    task.host.close_connections()


async def aclose_connections_task(task: Task) -> None:
    # The 'async def' wrapper exists so this task's colour matches the configured runner.
    # aclose_connections closes sync connections too, so a mixed cache is handled here.
    await task.host.aclose_connections()


def _resolve_connection(host: Host, connection: Optional[str]) -> str:
    """
    The connection a library task runs through for one host, by precedence (FR-009): the
    run-level argument first, then the host's own ``preferred_connection``.
    """
    if connection is not None:
        return connection

    # getattr, not a direct read: ``preferred_connection`` becomes a real inventory attribute in
    # Phase 6 (T033-T035). Until then Host does not carry it at all, so a direct read would raise
    # AttributeError instead of falling through to NoConnectionForHost. T035 replaces this with a
    # direct typed read.
    preferred = cast("Optional[str]", getattr(host, "preferred_connection", None))
    if preferred is not None:
        return preferred

    raise NoConnectionForHost(host.name)


def _resolve_implementation(
    host: Host, name: str, connection: str, *, is_async: bool
) -> Callable[..., Any]:
    """
    The implementation of task ``name`` for one host, or the exception that says why there is
    none (FR-008, FR-011).

    One function, three callers — the sync wrapper, the async wrapper and the ``fail_run``
    preflight — so a coverage report can never disagree with what dispatch actually does. It
    raises rather than returning a result object because the wrappers want the exception (research
    D8) and preflight simply catches it.
    """
    platform = host.platform
    implementation = (
        None
        if platform is None
        else TaskPluginRegister.get_implementation(name, platform, connection, is_async=is_async)
    )

    if implementation is None:
        # A host with no platform cannot match any key, so it takes the not-registered branch —
        # whose message names the missing platform rather than reporting a phantom None one.
        if platform is not None and TaskPluginRegister.has_any_colour(name, platform, connection):
            raise ImplementationColourMismatch(host.name, name, platform, connection, is_async)
        raise NoImplementationRegistered(
            host.name, name, platform, connection, TaskPluginRegister.registered_for(name)
        )

    # FR-025: which implementation was chosen is the single most useful fact when dispatch
    # surprises someone, and without this the only way to find out is reading nornir's source.
    logger.debug(
        "Host %r: task %r resolved to the %s implementation %r for platform %r over connection %r",
        host.name,
        name,
        _colour(is_async),
        implementation,
        platform,
        connection,
    )
    return implementation


def _validate_output(
    definition: "TaskDefinition[Any, OutputT]", value: Any, host: Host
) -> OutputT:
    """
    Confirm an implementation returned an instance of its contract's ``output_model`` (FR-010).

    An ``isinstance`` check, not a re-construction: the implementation author has the typed data
    already, so construction belongs where the field names are known (research D6).
    """
    if not isinstance(value, definition.output_model):
        raise TaskOutputValidationError(
            host.name, definition.name, definition.output_model, type(value)
        )
    return value


def _library_task(
    task: Task,
    *,
    definition: "TaskDefinition[InputT, OutputT]",
    connection: Optional[str],
    params: InputT,
) -> OutputT:
    """
    The synchronous per-host task :meth:`Nornir.run_task` hands to the runner: resolve, call,
    validate the output, return it.

    A plain module-level ``def`` on purpose (FR-015, research D10) — so ``Task.copy()`` works,
    ``pdb`` steps into the implementation from one frame up, and a traceback names real user code.
    Resolution and validation exceptions **propagate**: ``Task.start`` turns them into this host's
    failed ``Result`` with the processor hooks and failed-host bookkeeping already right.
    """
    implementation = _resolve_implementation(
        task.host,
        definition.name,
        _resolve_connection(task.host, connection),
        is_async=False,
    )
    return _validate_output(definition, implementation(task, params), task.host)


async def _alibrary_task(
    task: Task,
    *,
    definition: "TaskDefinition[InputT, OutputT]",
    connection: Optional[str],
    params: InputT,
) -> OutputT:
    """
    The asynchronous twin of :func:`_library_task`, which is what :meth:`Nornir.arun_task` hands to
    the runner: resolve, await, validate the output, return it.

    Two wrappers rather than one body that branches on colour (FR-015, research D10). A single
    callable cannot be both colours, so ``is_async_task`` would report one answer while the body did
    the other — and the runner's own colour guard would then fire on Nornir-generated work.

    Everything else matches :func:`_library_task` exactly, including letting resolution and
    validation exceptions **propagate**: ``Task.astart`` turns them into this host's failed
    ``Result`` with the processor hooks and failed-host bookkeeping already right.
    """
    implementation = _resolve_implementation(
        task.host,
        definition.name,
        _resolve_connection(task.host, connection),
        is_async=True,
    )
    return _validate_output(definition, await implementation(task, params), task.host)


def _resolve_definition(
    task: Union[str, "TaskDefinition[InputT, OutputT]"],
) -> "TaskDefinition[InputT, OutputT]":
    """The task's contract, whether the caller named it or handed the definition over (FR-020)."""
    if isinstance(task, TaskDefinition):
        return task
    return cast("TaskDefinition[InputT, OutputT]", TaskPluginRegister.get_task(task))


def _validate_on_missing(value: str) -> None:
    """
    Reject an unrecognised ``on_missing`` (FR-024).

    Never falls through to the permissive default: this parameter exists to gate change-bearing
    runs, so a typo that silently disabled the gate would be the one failure in this feature that
    fails *open*.
    """
    if value not in ON_MISSING_VALUES:
        raise ValueError(
            f"on_missing={value!r} is not recognised. Use 'skip' to let each uncovered host fail "
            f"individually, or 'fail_run' to abort the run before any device is contacted."
        )


def _validate_params(definition: "TaskDefinition[InputT, Any]", params: InputT) -> None:
    """
    Confirm ``params`` is an instance of the contract's ``input_model`` (FR-007).

    Field-level validation already happened in the caller's own code, at the line that constructed
    the model, so nornir's own check reduces to this (research D11).
    """
    if not isinstance(params, definition.input_model):
        raise TypeError(
            f"task {definition.name!r} takes its input as an instance of "
            f"{definition.input_model.__name__!r}, not {type(params).__name__!r}. Construct "
            f"{definition.input_model.__name__}(...) and pass the instance as 'params'."
        )


class Nornir:
    """
    This is the main object to work with. It contains the inventory and it serves
    as task dispatcher.

    Arguments:
        inventory (:obj:`nornir.core.inventory.Inventory`): Inventory to work with
        data(GlobalState): shared data amongst different iterations of nornir
        dry_run(``bool``): Whether if we are testing the changes or not
        config (:obj:`nornir.core.configuration.Config`): Configuration object

    Attributes:
        inventory (:obj:`nornir.core.inventory.Inventory`): Inventory to work with
        data(:obj:`nornir.core.GlobalState`): shared data amongst different iterations of nornir
        dry_run(``bool``): Whether if we are testing the changes or not
        config (:obj:`nornir.core.configuration.Config`): Configuration parameters
    """

    def __init__(
        self,
        inventory: Inventory,
        config: Optional[Config] = None,
        data: Optional[GlobalState] = None,
        processors: Optional[Processors] = None,
        runner: Optional[RunnerPlugin] = None,
    ) -> None:
        self.data = data if data is not None else GlobalState()
        self.inventory = inventory
        self.config = config or Config()
        self.processors = processors or Processors()
        self._runner = runner

    def __enter__(self) -> "Nornir":
        return self

    def __exit__(
        self,
        exc_type: Optional[Type[BaseException]] = None,
        exc_val: Optional[BaseException] = None,
        exc_tb: Optional[types.TracebackType] = None,
    ) -> None:
        self.close_connections(on_good=True, on_failed=True)

    def with_processors(self, processors: List[Processor]) -> "Nornir":
        """
        Given a list of Processor objects return a copy of the nornir object with the processors
        assigned to the copy. The original object is left unmodified.
        """
        return Nornir(**{**self._clone_parameters(), **{"processors": Processors(processors)}})

    def with_runner(self, runner: RunnerPlugin) -> "Nornir":
        """
        Given a runner return a copy of the nornir object with the runner
        assigned to the copy. The original object is left unmodified.
        """
        return Nornir(**{**self._clone_parameters(), **{"runner": runner}})

    def filter(self, *args: Any, **kwargs: Any) -> "Nornir":
        """
        See :py:meth:`nornir.core.inventory.Inventory.filter`

        Returns:
            :obj:`Nornir`: A new object with same configuration as ``self`` but filtered inventory.
        """
        b = Nornir(**self._clone_parameters())
        b.inventory = self.inventory.filter(*args, **kwargs)
        return b

    def run(
        self,
        task: Callable[..., Any],
        raise_on_error: Optional[bool] = None,
        on_good: bool = True,
        on_failed: bool = False,
        name: Optional[str] = None,
        **kwargs: Any,
    ) -> AggregatedResult:
        """
        Run task over all the hosts in the inventory.

        Arguments:
            task (``callable``): function or callable that will be run against each device in
              the inventory
            raise_on_error (``bool``): Override raise_on_error behavior
            on_good(``bool``): Whether to run or not this task on hosts marked as good
            on_failed(``bool``): Whether to run or not this task on hosts marked as failed
            **kwargs: additional argument to pass to ``task`` when calling it

        Raises:
            :obj:`nornir.core.exceptions.NornirExecutionError`: if at least a task fails
              and self.config.core.raise_on_error is set to ``True``

        Returns:
            :obj:`nornir.core.task.AggregatedResult`: results of each execution
        """
        run_task, run_on = self._prepare_run(task, on_good, on_failed, name, **kwargs)
        result = self.runner.run(run_task, run_on)
        return self._finalize_run(run_task, result, raise_on_error)

    async def arun(
        self,
        task: Callable[..., Any],
        raise_on_error: Optional[bool] = None,
        on_good: bool = True,
        on_failed: bool = False,
        name: Optional[str] = None,
        **kwargs: Any,
    ) -> AggregatedResult:
        """
        Async counterpart of :meth:`run`. Call this from inside a running event loop; it
        awaits the runner's async path instead of driving a loop of its own. Identical to
        :meth:`run` in every other respect.

        Arguments:
            task (``callable``): coroutine function that will be run against each device in
              the inventory
            raise_on_error (``bool``): Override raise_on_error behavior
            on_good(``bool``): Whether to run or not this task on hosts marked as good
            on_failed(``bool``): Whether to run or not this task on hosts marked as failed
            **kwargs: additional argument to pass to ``task`` when calling it

        Raises:
            :obj:`nornir.core.exceptions.RunnerNotAsyncError`: if the configured runner has
              no ``arun`` method
            :obj:`nornir.core.exceptions.NornirExecutionError`: if at least a task fails
              and self.config.core.raise_on_error is set to ``True``

        Returns:
            :obj:`nornir.core.task.AggregatedResult`: results of each execution
        """
        # Checked before anything is dispatched — a runner that cannot run this at all
        # should not have produced a task_started, and an AttributeError on `.arun` would
        # tell the user nothing about which runner to configure instead.
        if not hasattr(self.runner, "arun"):
            raise RunnerNotAsyncError(self.runner)
        runner = cast("AsyncRunnerPlugin", self.runner)

        run_task, run_on = self._prepare_run(task, on_good, on_failed, name, **kwargs)
        result = await runner.arun(run_task, run_on)
        return self._finalize_run(run_task, result, raise_on_error)

    def run_task(
        self,
        task: Union[str, TaskDefinition[InputT, OutputT]],
        params: InputT,
        *,
        connection: Optional[str] = None,
        on_missing: str = "skip",
        raise_on_error: Optional[bool] = None,
        on_good: bool = True,
        on_failed: bool = False,
        name: Optional[str] = None,
    ) -> AggregatedResult:
        """
        Run a registered library task over all the hosts in the inventory, resolving a
        *synchronous* implementation per host from its ``(platform, connection)`` pair.

        Colour is decided by this entry point, never sniffed (FR-006): a synchronous per-host task
        is always what reaches the runner, so an async runner correctly rejects it with
        :obj:`nornir.core.exceptions.SyncTaskOnAsyncRunnerError` — the caller used the wrong entry
        point.

        Arguments:
            task: the registered task name, or the
              :obj:`nornir.core.tasks.TaskDefinition` itself, which is also what keeps a call
              site's types
            params: an **already-constructed** instance of the task's ``input_model``. One
              instance rather than ``**kwargs`` because this method has keyword parameters of its
              own, which would otherwise make an input field called ``name`` or ``connection``
              permanently unreachable
            connection (``str``): run-level connection override, highest precedence. ``None`` means
              each host's own ``preferred_connection``
            on_missing (``str``): ``"skip"`` (the default) lets each uncovered host fail
              individually — it is *not* omitted from the results; ``"fail_run"`` aborts the run
              before any device is contacted
            raise_on_error (``bool``): Override raise_on_error behavior
            on_good(``bool``): Whether to run or not this task on hosts marked as good
            on_failed(``bool``): Whether to run or not this task on hosts marked as failed
            name (``str``): name of the run, defaults to the task's registered name

        Raises:
            :obj:`nornir.core.exceptions.PluginNotRegistered`: the task name is not registered
            :obj:`TypeError`: ``params`` is not an instance of the task's ``input_model``
            :obj:`ValueError`: ``on_missing`` is not one of ``"skip"`` / ``"fail_run"``
            :obj:`nornir.core.exceptions.NornirExecutionError`: as :meth:`run` does, when
              raise_on_error applies

        Returns:
            :obj:`nornir.core.task.AggregatedResult`: results of each execution, each
              ``Result.result`` an instance of the task's ``output_model`` unless that host failed
        """
        # Everything in this block happens before a Task exists, so a bad call never emits a
        # task_started hook it will not follow with task_completed, and never contacts a device
        # (FR-007, FR-020, FR-024).
        definition = _resolve_definition(task)
        _validate_on_missing(on_missing)
        _validate_params(definition, params)
        if on_missing == "fail_run":
            # The preflight coverage pass is T030 (US3). Raising keeps the gate *closed*: letting
            # "fail_run" fall through to "skip" behaviour would run a change-bearing task
            # unguarded, which is precisely the fail-open mode the design forbids. T030 replaces
            # this raise with the preflight call.
            raise NotImplementedError(
                "on_missing='fail_run' is not implemented yet, and this run was not started "
                "rather than being run unguarded. Use on_missing='skip' and inspect "
                "result.failed_hosts instead."
            )

        wrapper_task, run_on = self._prepare_run(
            _library_task,
            on_good,
            on_failed,
            name or definition.name,
            definition=definition,
            connection=connection,
            params=params,
        )
        result = self.runner.run(wrapper_task, run_on)
        return self._finalize_run(wrapper_task, result, raise_on_error)

    async def arun_task(
        self,
        task: Union[str, TaskDefinition[InputT, OutputT]],
        params: InputT,
        *,
        connection: Optional[str] = None,
        on_missing: str = "skip",
        raise_on_error: Optional[bool] = None,
        on_good: bool = True,
        on_failed: bool = False,
        name: Optional[str] = None,
    ) -> AggregatedResult:
        """
        Async counterpart of :meth:`run_task`, with an identical signature — exactly as
        :meth:`arun`'s is to :meth:`run`'s. Call this from inside a running event loop; it resolves
        an *asynchronous* implementation per host and awaits it.

        Colour is decided by this entry point, never sniffed (FR-006): a host whose
        ``(platform, connection)`` pair carries only a synchronous implementation fails with
        :obj:`nornir.core.exceptions.ImplementationColourMismatch`, which names the colour that
        *is* available — it is not silently bridged, and it does not look like a dispatch miss.

        Arguments: identical to :meth:`run_task`'s, which documents them.

        Raises:
            :obj:`nornir.core.exceptions.RunnerNotAsyncError`: if the configured runner has no
              ``arun`` method. Raised before anything is dispatched
            everything :meth:`run_task` raises

        Returns:
            :obj:`nornir.core.task.AggregatedResult`: as :meth:`run_task` does
        """
        # First, before even the argument checks: a runner that cannot run this at all should not
        # have produced a task_started, and an AttributeError on `.arun` would tell the user
        # nothing about which runner to configure instead. Mirrors :meth:`arun`.
        if not hasattr(self.runner, "arun"):
            raise RunnerNotAsyncError(self.runner)
        runner = cast("AsyncRunnerPlugin", self.runner)

        # The same ordered checks run_task makes, for the same reason: everything here happens
        # before a Task exists, so a bad call never emits a task_started hook it will not follow
        # with task_completed, and never contacts a device (FR-007, FR-020, FR-024).
        definition = _resolve_definition(task)
        _validate_on_missing(on_missing)
        _validate_params(definition, params)
        if on_missing == "fail_run":
            # As in run_task: the preflight coverage pass is T030 (US3), and until it lands the
            # gate stays *closed*. Accepting "fail_run" and then running unguarded is the one
            # fail-open mode this feature must not have.
            raise NotImplementedError(
                "on_missing='fail_run' is not implemented yet, and this run was not started "
                "rather than being run unguarded. Use on_missing='skip' and inspect "
                "result.failed_hosts instead."
            )

        # Named after the contract, not after the private wrapper, so the two entry points produce
        # identically-named AggregatedResults for the same task (SC-002).
        wrapper_task, run_on = self._prepare_run(
            _alibrary_task,
            on_good,
            on_failed,
            name or definition.name,
            definition=definition,
            connection=connection,
            params=params,
        )
        result = await runner.arun(wrapper_task, run_on)
        return self._finalize_run(wrapper_task, result, raise_on_error)

    def _prepare_run(
        self,
        task: Callable[..., Any],
        on_good: bool,
        on_failed: bool,
        name: Optional[str],
        **kwargs: Any,
    ) -> tuple[Task, list[Host]]:
        """Everything :meth:`run` and :meth:`arun` do before handing over to the runner."""
        run_task = Task(
            task,
            self,
            global_dry_run=self.data.dry_run,
            name=name,
            processors=self.processors,
            **kwargs,
        )
        self.processors.task_started(run_task)

        run_on = []
        if on_good:
            for hostname, host in self.inventory.hosts.items():
                if hostname not in self.data.failed_hosts:
                    run_on.append(host)
        if on_failed:
            for hostname, host in self.inventory.hosts.items():
                if hostname in self.data.failed_hosts:
                    run_on.append(host)

        num_hosts = len(run_on)
        if num_hosts:
            logger.info(
                "Running task %r with args %s on %d hosts",
                run_task.name,
                kwargs,
                num_hosts,
            )
        else:
            logger.warning("Task %r has not been run – 0 hosts selected", run_task.name)

        return run_task, run_on

    def _finalize_run(
        self,
        run_task: Task,
        result: AggregatedResult,
        raise_on_error: Optional[bool],
    ) -> AggregatedResult:
        """Everything :meth:`run` and :meth:`arun` do once the runner has returned."""
        raise_on_error = (
            raise_on_error if raise_on_error is not None else self.config.core.raise_on_error
        )
        if raise_on_error:
            result.raise_on_error()
        else:
            self.data.failed_hosts.update(result.failed_hosts.keys())

        self.processors.task_completed(run_task, result)

        return result

    def dict(self) -> Dict[str, Any]:
        """Return a dictionary representing the object."""
        return {"data": self.data.dict(), "inventory": self.inventory.dict()}

    def close_connections(self, on_good: bool = True, on_failed: bool = False) -> None:
        # The colour rule cuts one way only: it constrains *user* tasks. Nornir's own
        # internal tasks adapt to the configured runner instead of being rejected by it —
        # an unconditionally sync inner task here made `with nornir_object:` raise on exit
        # for every user of an async runner, because the framework's own housekeeping
        # tripped the guard meant for user mistakes. Any future internal task added to core
        # must dispatch on runner colour the same way or it will reintroduce that bug.
        close_task: Callable[[Task], Any] = (
            aclose_connections_task if hasattr(self.runner, "arun") else close_connections_task
        )
        self.run(task=close_task, on_good=on_good, on_failed=on_failed)

    async def aclose_connections(self, on_good: bool = True, on_failed: bool = False) -> None:
        """
        Async counterpart of :meth:`close_connections`. No colour dispatch needed here:
        :meth:`arun` already rejects a runner without an async path, so the async inner
        task is always the right one.

        Deliberately no ``__aenter__``/``__aexit__`` to go with it — ``try``/``finally``
        around ``await nr.aclose_connections()`` covers the same ground.
        """
        await self.arun(task=aclose_connections_task, on_good=on_good, on_failed=on_failed)

    @property
    def runner(self) -> RunnerPlugin:
        if self._runner:
            return self._runner

        raise PluginNotRegistered("Runner plugin not registered")

    def _clone_parameters(self) -> Dict[str, Any]:
        return {
            "data": self.data,
            "inventory": self.inventory,
            "config": self.config,
            "processors": self.processors,
            "runner": self._runner,
        }

    @classmethod
    def get_validators(cls) -> Generator[Callable[["Nornir"], "Nornir"], None, None]:
        yield cls.validate

    @classmethod
    def validate(cls, v: "Nornir") -> "Nornir":
        if not isinstance(v, cls):
            raise ValueError(f"Nornir: Nornir expected not {type(v)}")
        return v
