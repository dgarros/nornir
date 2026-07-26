"""
The task-library registry.

:class:`TaskRegister` holds the task *contracts* by name and the *implementations* by
``(name, platform, connection, is_async)``. It deliberately reuses :class:`PluginRegister`'s shape
— ``register`` / ``deregister`` / ``deregister_all`` / ``auto_register`` and its
``PluginAlreadyRegistered`` / ``PluginNotRegistered`` semantics — while owning its own storage.

**Why it is not a `PluginRegister`.** ``PluginRegister`` declares ``available`` as a *class*
attribute, so every register in the process shares one namespace — verified at planning time,
``ConnectionPluginRegister.available is RunnersPluginRegister.available`` is ``True``. Layering task
names onto that would make a task called ``threaded`` collide with the ``threaded`` runner. Task
names occupy their own namespace instead, which is what the instance-level ``_available`` and
``_definitions`` below buy. The shared-namespace wart in ``PluginRegister`` is a pre-existing bug
and is deliberately neither fixed nor inherited here; see research.md D1.

**Colour is derived, never declared** (research D2): :func:`nornir.core.task.is_async_task` reads it
off the callable at registration time, so it cannot disagree with the function.

Registration is a **setup-time** activity. Reads during a run are plain dict lookups and are safe
under the threaded runner; mutating the registry while a run is in flight is unsupported, as it is
for every existing nornir register.
"""

from importlib import metadata
from typing import Any, Callable, Dict, List, Optional, Tuple

from nornir.core.exceptions import PluginAlreadyRegistered, PluginNotRegistered
from nornir.core.task import is_async_task
from nornir.core.tasks import TaskDefinition

TASKS_PLUGIN_PATH = "nornir.tasks"

ImplementationKey = Tuple[str, str, str, bool]
"""``(task name, platform, connection, is_async)`` — a tuple rather than a composite string so that
a platform or connection name containing a separator cannot mis-key (research D3)."""

# Attached by @nornir.core.tasks.implements. Order matters: it is the order of the key's first
# three elements.
IDENTIFYING_ATTRIBUTES = ("nornir_task_name", "nornir_platform", "nornir_connection")


class TaskRegister:
    def __init__(self, entry_point: str) -> None:
        self._entry_point = entry_point
        self._available: Dict[ImplementationKey, Callable[..., Any]] = {}
        self._definitions: Dict[str, TaskDefinition[Any, Any]] = {}

    def register_task(self, definition: TaskDefinition[Any, Any]) -> None:
        """Registers a task contract under its own name.

        Args:
            definition: the task contract

        Raises:
            :obj:`nornir.core.exceptions.PluginAlreadyRegistered` if a different contract was
                already registered under the same name. Re-registering the identical object is
                accepted silently, matching :obj:`PluginRegister`.
        """
        existing = self._definitions.get(definition.name)
        if existing is None:
            self._definitions[definition.name] = definition
        elif existing != definition:
            raise PluginAlreadyRegistered(
                f"task {definition!r} can't be registered as {definition.name!r} because task "
                f"{existing!r} was already registered under this name"
            )

    def get_task(self, name: str) -> TaskDefinition[Any, Any]:
        """Fetches a task contract by name.

        Args:
            name: name of the task

        Raises:
            :obj:`nornir.core.exceptions.PluginNotRegistered`
        """
        if name not in self._definitions:
            raise PluginNotRegistered(f"task {name!r} is not registered")
        return self._definitions[name]

    def register(self, implementation: Callable[..., Any], name: Optional[str] = None) -> None:
        """Registers one implementation, reading its identity off the callable itself.

        Args:
            implementation: a callable decorated with :func:`nornir.core.tasks.implements`
            name: a human label used in messages only — identity comes from the callable's own
                attributes, never from this string

        Raises:
            :obj:`ValueError` if the callable does not describe itself
            :obj:`nornir.core.exceptions.PluginAlreadyRegistered` if a different implementation was
                already registered for the same ``(name, platform, connection, is_async)`` key.
                The same key in the *other* colour is not a conflict — that is the supported way to
                ship both.
        """
        label = name or str(getattr(implementation, "__name__", implementation))
        key = self._identify(implementation, label)
        existing = self._available.get(key)
        if existing is None:
            self._available[key] = implementation
        elif existing != implementation:
            raise PluginAlreadyRegistered(
                f"implementation {label!r} ({implementation}) can't be registered for {key} "
                f"because {existing} was already registered for it"
            )

    def deregister(self, key: ImplementationKey) -> None:
        """Deregisters a registered implementation by its key.

        Args:
            key: ``(task name, platform, connection, is_async)``

        Raises:
            :obj:`nornir.core.exceptions.PluginNotRegistered`
        """
        if key not in self._available:
            raise PluginNotRegistered(f"implementation {key} is not registered")
        self._available.pop(key)

    def deregister_all(self) -> None:
        """Deregisters every implementation *and* every task contract."""
        self._available = {}
        self._definitions = {}

    def get_implementation(
        self, name: str, platform: str, connection: str, is_async: bool
    ) -> Optional[Callable[..., Any]]:
        """
        Exact lookup. Returns ``None`` on a miss rather than raising: which of the two coverage-gap
        exceptions applies is the caller's decision, and :meth:`has_any_colour` is what
        distinguishes them.
        """
        return self._available.get((name, platform, connection, is_async))

    def has_any_colour(self, name: str, platform: str, connection: str) -> bool:
        """``True`` if an implementation is registered for this triple in either colour."""
        return any(
            (name, platform, connection, is_async) in self._available for is_async in (False, True)
        )

    def registered_for(self, name: str) -> List[Tuple[str, str, bool]]:
        """
        The ``(platform, connection, is_async)`` triples registered for one task name.

        This is what lets :obj:`nornir.core.exceptions.NoImplementationRegistered` answer "what
        *is* available?" at the moment of confusion. Deliberately not a discovery API — it is a
        per-name scan over the flat dict, executed on the failure path only.
        """
        return [
            (platform, connection, is_async)
            for (task_name, platform, connection, is_async) in self._available
            if task_name == name
        ]

    def auto_register(self) -> None:
        """
        Registers every implementation published through the ``nornir.tasks`` entry-point group.

        An entry point's target is either one implementation or a list/tuple of them, so a vendor
        package can publish its whole set through a single entry point. The entry-point *name* is a
        label used in messages only (research D4).
        """
        for entry_point in metadata.entry_points(group=self._entry_point):
            target = entry_point.load()
            implementations = target if isinstance(target, (list, tuple)) else [target]
            for implementation in implementations:
                self.register(implementation, entry_point.name)

    def _identify(self, implementation: Callable[..., Any], label: str) -> ImplementationKey:
        """Reads the self-describing attributes and derives the colour from the callable."""
        identity = []
        for attribute in IDENTIFYING_ATTRIBUTES:
            value = getattr(implementation, attribute, None)
            if value is None:
                raise ValueError(
                    f"implementation {label!r} ({implementation}) has no {attribute!r} attribute "
                    f"and cannot be registered. Decorate it with "
                    f"@implements(task, platform=..., connection=...) so that it describes itself."
                )
            identity.append(value)
        task_name, platform, connection = identity
        return (task_name, platform, connection, is_async_task(implementation))


TaskPluginRegister: TaskRegister = TaskRegister(TASKS_PLUGIN_PATH)
