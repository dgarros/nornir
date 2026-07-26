"""
Task-library contracts.

A :class:`TaskDefinition` is the *named* unit an implementation is written against — what the task
is called, what it takes, and what it returns. It is deliberately colour-neutral: one definition
serves both a synchronous and an asynchronous implementation of the same operation.

Two **sibling** protocols describe the callables that implement it: :class:`TaskImplementation` for
synchronous implementations and :class:`AsyncTaskImplementation` for asynchronous ones. An
implementation package may ship either or both, and both register through the *same*
:data:`nornir.core.plugins.tasks.TaskPluginRegister` — the ``nornir.tasks`` entry-point group.

**Why this is two protocols rather than one carrying both members.** ``typing.Protocol`` has no
notion of an optional member, so a single protocol declaring both a ``__call__`` and an
``async __call__`` would make *every* single-colour implementation non-conforming under mypy — and
during the migration to async, shipping one colour is the common case, not the exception. This is
the same reasoning, and the same shape, as
:class:`nornir.core.plugins.connections.ConnectionPlugin` /
:class:`~nornir.core.plugins.connections.AsyncConnectionPlugin`. See research.md D7.

**What core requires of a model.** Exactly two capabilities, so that core imports no model library
and a task author may use a standard-library ``@dataclass``, a Pydantic ``BaseModel``, or anything
else:

1. Constructing the model raises when given invalid data. Core never constructs one — the *caller*
   does, for input, and the *implementation* does, for output.
2. ``isinstance(value, Model)`` is meaningful. This is the check core actually performs, on both
   ends.

``TypedDict`` satisfies neither (it is not a runtime class and fails ``isinstance``) and is
therefore unsupported.
"""

from typing import TYPE_CHECKING, Any, Callable, Generic, Protocol, Type, TypeVar, Union, cast

if TYPE_CHECKING:
    from nornir.core.task import Task


InputT = TypeVar("InputT")
OutputT = TypeVar("OutputT")

# The protocols below need their own type variables: ``params`` is an argument and the payload is a
# return value, so mypy requires the first to be contravariant and the second covariant. The
# invariant pair above is correct for TaskDefinition, where both appear inside ``Type[...]``.
InputT_contra = TypeVar("InputT_contra", contravariant=True)
OutputT_co = TypeVar("OutputT_co", covariant=True)

F = TypeVar("F", bound=Callable[..., Any])


class TaskDefinition(Generic[InputT, OutputT]):
    """
    A named task contract. Colour-neutral: one definition serves both a synchronous and an
    asynchronous implementation of the same operation.

    Arguments:
        name: registry name, e.g. ``"get_config"``
        input_model: type the caller constructs and core ``isinstance``-checks the ``params``
            argument against
        output_model: type an implementation must return an instance of

    Generic on purpose, but the two parameters buy different things. ``InputT`` is a *static*
    guarantee: a ``TaskDefinition[GetConfigInput, GetConfigOutput]`` handed to
    :meth:`nornir.core.Nornir.run_task` is what makes mypy check the ``params`` argument at the
    call site. ``OutputT`` is a *runtime* one: it types ``output_model``, which core
    ``isinstance``-checks every payload against (FR-010). It does **not** reach the return type —
    ``run_task`` returns an ordinary ``AggregatedResult`` and ``Result.result`` stays ``Any`` to a
    type checker, whether the definition was passed or the task was named.
    """

    def __init__(self, name: str, input_model: Type[InputT], output_model: Type[OutputT]) -> None:
        if not name.strip():
            raise ValueError(
                "a task definition needs a non-empty 'name': it is the key implementations are "
                "registered and looked up under"
            )
        self._name = name
        self._input_model = input_model
        self._output_model = output_model

    @property
    def name(self) -> str:
        return self._name

    @property
    def input_model(self) -> Type[InputT]:
        return self._input_model

    @property
    def output_model(self) -> Type[OutputT]:
        return self._output_model

    def __repr__(self) -> str:
        return "{}({!r})".format(self.__class__.__name__, self._name)


class TaskImplementation(Protocol[InputT_contra, OutputT_co]):
    """Synchronous implementation of a :class:`TaskDefinition` for one platform/connection pair."""

    def __call__(self, task: "Task", params: InputT_contra) -> OutputT_co:
        """
        Run the operation against ``task.host`` and return an instance of the contract's
        ``output_model``.

        The transport MUST be obtained through ``task.host.get_connection(...)``, and no
        loop-bound state may be held across calls. Raising fails this host only: the exception
        becomes a failed :class:`nornir.core.task.Result` through the ordinary path.
        """


class AsyncTaskImplementation(Protocol[InputT_contra, OutputT_co]):
    """
    Asynchronous counterpart of :class:`TaskImplementation`. Opt-in: an implementation that does
    not provide it is still a perfectly valid :class:`TaskImplementation`.
    """

    async def __call__(self, task: "Task", params: InputT_contra) -> OutputT_co:
        """
        Async counterpart of :meth:`TaskImplementation.__call__`. It MUST NOT block the event
        loop, and MUST obtain its transport through ``await task.host.aget_connection(...)``.

        The parameter list is identical to the synchronous protocol's, in the same order, so
        porting an implementation between colours is ``def`` → ``async def`` plus ``await`` and
        nothing else.
        """


def implements(
    task: Union[str, TaskDefinition[Any, Any]],
    *,
    platform: str,
    connection: str,
) -> Callable[[F], F]:
    """
    Mark a callable as an implementation of ``task`` for one ``(platform, connection)`` pair.

    Arguments:
        task: the task name, or the :class:`TaskDefinition` itself
        platform: the ``host.platform`` value this implementation serves
        connection: the name of the connection plugin it drives

    Returns the function **unchanged**, with ``nornir_task_name`` / ``nornir_platform`` /
    ``nornir_connection`` attached, so it stays directly callable and directly testable without
    going anywhere near the registry.

    Colour is deliberately **not** an argument: it is derived from the callable itself at
    registration time by :func:`nornir.core.task.is_async_task`. A declared colour would be a
    second source of truth that can disagree with the function, and the disagreement would only
    surface at device-contact time.

    Raises:
        ValueError: the callable already carries the identifying attributes. One callable holds
            exactly one ``(platform, connection)`` identity, so stacking the decorator would
            keep only the outermost mark and silently drop the rest.
    """
    name = task if isinstance(task, str) else task.name

    def decorator(implementation: F) -> F:
        marked_already = getattr(implementation, "nornir_task_name", None)
        if marked_already is not None:
            raise ValueError(
                f"{getattr(implementation, '__name__', implementation)!r} is already marked as an "
                f"implementation of {marked_already!r} for platform "
                f"{getattr(implementation, 'nornir_platform', None)!r} over connection "
                f"{getattr(implementation, 'nornir_connection', None)!r}, so it cannot also "
                f"implement {name!r} for platform {platform!r} over connection {connection!r}. "
                f"The three identifying attributes are a single value each: stacking @implements "
                f"would keep only the outermost pair and register nothing for the others. Define "
                f"one function per (platform, connection) pair — they may all delegate to a "
                f"shared helper."
            )

        # cast rather than three setattr calls or a type: ignore — the attributes are new by
        # definition, so there is nothing on F for mypy to check them against.
        marked = cast("Any", implementation)
        marked.nornir_task_name = name
        marked.nornir_platform = platform
        marked.nornir_connection = connection
        return implementation

    return decorator
