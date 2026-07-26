# Public API Contract: Task Library

**Feature**: `specs/002-task-library` | **Date**: 2026-07-26

Nornir is a library, so its interface contract is the public Python surface: everything importable from
`nornir` without a leading underscore, plus the plugin protocols (Constitution VI).

**Every entry below is additive.** No existing signature, protocol member, default value, or entry-point
name changes. The release is a **MINOR** version (FR-021).

Signatures use 3.10-compatible syntax matching the existing codebase style (`Optional[X]`, `Dict[K, V]`,
`List[X]`).

---

## 1. `nornir.core.tasks` — new module

### `TaskDefinition` — new public class

```python
InputT = TypeVar("InputT")
OutputT = TypeVar("OutputT")


class TaskDefinition(Generic[InputT, OutputT]):
    """
    A named task contract. Colour-neutral: one definition serves both a synchronous and an
    asynchronous implementation of the same operation.

    Arguments:
        name: registry name, e.g. "get_config"
        input_model: type constructed from the caller's kwargs to validate them
        output_model: type an implementation must return an instance of
    """

    def __init__(self, name: str, input_model: Type[InputT], output_model: Type[OutputT]) -> None: ...

    @property
    def name(self) -> str: ...
    @property
    def input_model(self) -> Type[InputT]: ...
    @property
    def output_model(self) -> Type[OutputT]: ...
```

**What core requires of a model** — exactly two capabilities, and core imports no model library
(FR-019):

| # | Requirement |
|---|-------------|
| M1 | Constructing the model MUST raise when given invalid data. Core never constructs it — the *caller* does, for input, and the *implementation* does, for output — so this is a requirement on the model's usefulness, not on core's code path. |
| M2 | `isinstance(value, Model)` MUST be meaningful. This is the check core actually performs, on both ends. |

A standard-library `@dataclass` and a Pydantic `BaseModel` both satisfy these unmodified. `TypedDict` does
not (no runtime class, fails `isinstance`) and is unsupported.

**Consequence, stated so no one is surprised**: the exception raised by invalid *field* data is the
*model's*, not Nornir's — `TypeError` from a dataclass, `ValidationError` from Pydantic — and it is raised
at the caller's construction site, before Nornir is involved at all. Nornir's own contribution is the
`isinstance` check on the instance it is handed, which raises `TypeError` naming the expected model.

### `TaskImplementation` / `AsyncTaskImplementation` — new protocols

```python
# Variance-correct type parameters: contravariant in the parameter position, covariant in the
# return. The invariant InputT / OutputT declared in §1 cannot be reused here — mypy rejects an
# invariant type variable in a protocol that needs a contravariant one.
InputT_contra = TypeVar("InputT_contra", contravariant=True)
OutputT_co = TypeVar("OutputT_co", covariant=True)


class TaskImplementation(Protocol[InputT_contra, OutputT_co]):
    def __call__(self, task: Task, params: InputT_contra) -> OutputT_co: ...


class AsyncTaskImplementation(Protocol[InputT_contra, OutputT_co]):
    async def __call__(self, task: Task, params: InputT_contra) -> OutputT_co: ...
```

Sibling protocols, not one protocol with both members — `typing.Protocol` has no optional members, so a
combined protocol would make every single-colour implementation non-conforming under mypy. Same reasoning,
same shape as `ConnectionPlugin` / `AsyncConnectionPlugin`.

Parameter lists are identical in both colours and in the same order, so porting between colours is `def` →
`async def` plus `await`.

**Conformance requirements**:

| # | Requirement |
|---|-------------|
| I1 | MUST return an instance of the contract's `output_model`; a mapping is not accepted. |
| I2 | MUST obtain its transport via `task.host.get_connection(...)` or `await task.host.aget_connection(...)`. |
| I3 | MUST NOT hold loop-bound state across calls. |
| I4 | An async implementation MUST NOT block the event loop. |
| I5 | MUST let connection-colour and loop-binding errors propagate unwrapped. |
| I6 | MAY raise to fail its own host; the failure becomes a failed `Result` through the normal path. |

### `implements` — new decorator

```python
def implements(
    task: Union[str, TaskDefinition[Any, Any]],
    *,
    platform: str,
    connection: str,
) -> Callable[[F], F]:
    """
    Mark a callable as an implementation of `task` for one (platform, connection) pair.

    Returns the function unchanged, with nornir_task_name / nornir_platform /
    nornir_connection attached. Colour is NOT an argument — it is derived from the
    function at registration time.

    Raises:
        ValueError: the callable already carries those attributes (a stacked @implements).
    """
```

**One identity per callable.** The three attributes hold one value each, so a second `@implements` on the
same callable could only overwrite the first — the outermost pair would register and the inner ones would
vanish silently. It therefore raises `ValueError` naming both colliding pairs. One function per
`(platform, connection)` pair, delegating to a shared helper if they share a body.

---

## 2. `nornir.core.plugins.tasks` — new module

```python
TASKS_PLUGIN_PATH = "nornir.tasks"

ImplementationKey = Tuple[str, str, str, bool]   # (name, platform, connection, is_async)


class TaskRegister:
    def __init__(self, entry_point: str) -> None: ...

    def register_task(self, definition: TaskDefinition[Any, Any]) -> None: ...
    def get_task(self, name: str) -> TaskDefinition[Any, Any]: ...

    def register(self, implementation: Callable[..., Any], name: Optional[str] = None) -> None: ...
    def deregister(self, key: ImplementationKey) -> None: ...
    def deregister_all(self) -> None: ...

    def get_implementation(
        self, name: str, platform: str, connection: str, is_async: bool
    ) -> Optional[Callable[..., Any]]: ...
    def has_any_colour(self, name: str, platform: str, connection: str) -> bool: ...

    def auto_register(self) -> None: ...


TaskPluginRegister: TaskRegister = TaskRegister(TASKS_PLUGIN_PATH)
```

**Not** a `PluginRegister` instantiation. `PluginRegister.available` is a *class* attribute shared by every
register in the process — verified at planning time, so `ConnectionPluginRegister.available is
RunnersPluginRegister.available` is `True`. `TaskRegister` owns instance-level storage so that task names
occupy their own namespace and cannot collide with plugin names.

**Contract**:

| Aspect | Guarantee |
|--------|-----------|
| Colour | derived via `nornir.core.task.is_async_task`; never an argument |
| Conflict, same key + different object | `PluginAlreadyRegistered` |
| Conflict, same key + identical object | accepted silently, matching `PluginRegister` |
| Same `(name, platform, connection)` in both colours | both registered — the supported way to ship both |
| Unknown task name via `get_task` | `PluginNotRegistered` |
| Missing self-describing attribute | `ValueError` naming the attribute and `@implements` |
| Lookup miss | `get_implementation` returns `None`; the caller chooses which gap exception applies |
| Entry-point target | one implementation, or a list/tuple of them |
| Namespace isolation | a task named `threaded` does not collide with the `threaded` runner |

**Entry-point group** — new, declared in `pyproject.toml` by *implementation* packages:

```toml
[project.entry-points."nornir.tasks"]
my_vendor = "nornir_myvendor.tasks:IMPLEMENTATIONS"
```

The entry-point *name* is a human label used in conflict messages. Identity comes from the implementation's
own attributes, not from this string.

**Where `auto_register()` is called** — `nornir/init_nornir.py`, alongside the four existing calls
(`InventoryPluginRegister`, `TransformFunctionRegister`, `RunnersPluginRegister`,
`ConnectionPluginRegister`). Without this wiring FR-022 and SC-007 are unachievable: an installed
implementation package would never be discovered, and the caller *would* have to register explicitly. This
is the only change to `init_nornir.py` — one added line, no signature change.

**Registration is a setup-time activity.** Reads during a run are plain dict lookups and safe under the
threaded runner; mutating the registry while a run is in flight is unsupported, as it is for every existing
Nornir register.

---

## 3. `nornir.core.Nornir` — new members

```python
def run_task(
    self,
    task: Union[str, TaskDefinition[InputT, Any]],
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
    Run a registered library task across the inventory, resolving a synchronous
    implementation per host from (platform, connection).

    Raises:
        PluginNotRegistered: the task name is not registered
        TypeError: params is not an instance of the task's input_model
        ValueError: on_missing is not one of "skip" | "fail_run"
        TaskCoverageError: on_missing="fail_run" and one or more hosts are uncovered
        NornirExecutionError: as run() does, when raise_on_error applies
    """


async def arun_task(
    self,
    task: Union[str, TaskDefinition[InputT, Any]],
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
    Async counterpart of run_task. Call from inside a running event loop; resolves an
    asynchronous implementation per host.

    Raises:
        RunnerNotAsyncError: the configured runner has no arun method
        (everything run_task raises)
    """
```

`arun_task`'s signature is identical to `run_task`'s, exactly as `arun`'s is to `run`'s.

| Parameter | Meaning |
|-----------|---------|
| `task` | registered name, or the `TaskDefinition` itself (which is also how a typed call site keeps its types) |
| `params` | an **already-constructed instance** of the contract's `input_model` |
| `connection` | run-level override; highest precedence. `None` → each host's `preferred_connection` |
| `on_missing` | `"skip"` (default) per-host graceful failure, or `"fail_run"` preflight abort |
| `raise_on_error`, `on_good`, `on_failed`, `name` | identical in meaning to `run` / `arun` |

**Why `params` is one instance and not `**kwargs`.** The methods have keyword parameters of their own —
`name`, `connection`, `on_missing`, `raise_on_error`, `on_good`, `on_failed`. A `**params` form would let
those shadow input fields of the same name, making an input field called `name` permanently unreachable.
`name` is an entirely ordinary field name for a network operation, so the collision is not hypothetical. A
single instance also means field-level validation already happened — at construction, in the caller's own
code, where the traceback points at the offending line — so Nornir's check reduces to confirming the
instance is of the declared model.

**`on_missing` is validated, not merely defaulted.** An unrecognised value raises `ValueError` naming the
accepted values (FR-024). It must never fall through to `"skip"`: this parameter exists to gate
change-bearing runs, so a typo that silently disabled the gate would be a failure that fails *open*.

**Note on `"skip"`**: the name is inherited from the source PRD and is slightly misleading — an uncovered
host is **not** skipped. It runs, fails, and appears in `failed_hosts` and in the `AggregatedResult` like
any other failed host. Nothing is omitted from the results.

**Ordering guarantees**:

1. The task name is resolved, `params` type-checked, and `on_missing` validated **before** anything else —
   no `Task` is built, no `task_started` hook fires, no host is dispatched, no device is contacted (FR-007,
   FR-020, FR-024).
2. Under `on_missing="fail_run"`, coverage is checked next; on any gap the call raises and no device is
   contacted (FR-012).
3. Only then does execution proceed through the existing `_prepare_run` → runner → `_finalize_run` path.

**Extent of the static-typing promise, stated honestly.** Generics make the call site's *input* type-safe:
given `TaskDefinition[GetConfigInput, GetConfigOutput]`, mypy binds `InputT` and checks the `params`
argument. That is where the static promise stops.

- The **payload is not statically typed**. `run_task` / `arun_task` return a plain `AggregatedResult`
  (clarification D1 — a bespoke generic result container was rejected), and `Result.result` is `Any`, with
  or without the definition being passed. `reveal_type(r["h"][0].result)` is `Any` either way. `OutputT`
  therefore does not appear in the two entry-point signatures at all — they take
  `Union[str, TaskDefinition[InputT, Any]]`, because a type variable used exactly once binds to nothing
  and would advertise a promise the signature cannot keep. `TaskDefinition` itself stays generic on both:
  `output_model` is genuinely `Type[OutputT]`, and it is what the runtime check consumes.
- The **output is guaranteed at runtime**: every payload is `isinstance`-checked against `output_model`,
  and a host whose implementation returns anything else fails with `TaskOutputValidationError` (FR-010).
- The **registration** boundary is not statically checked either — `TaskRegister.register` accepts
  `Callable[..., Any]`, because expressing "this callable's signature matches that definition's models"
  needs higher-kinded generics Python does not have.

Statically-checked input, runtime-validated output — not typed end to end.

**Colour is decided by the entry point, never sniffed** (FR-006). `run_task` always builds a sync wrapper,
so an async runner is the wrong runner for it and it raises the existing `SyncTaskOnAsyncRunnerError` —
with the message naming `arun_task` rather than nornir's private wrapper. `arun_task` raises the existing
`RunnerNotAsyncError` on a runner with no `arun`, mirroring `arun`. **Both checks are made before
`_prepare_run`**, symmetrically: a runner that cannot run the work at all must not produce a
`task_started` that no `task_completed` follows, and letting the runner's own guard refuse from inside
`runner.run()` did exactly that. `nr.run()` is untouched and keeps its own message.

**`params` is not written to the log.** The INFO line `_prepare_run` emits reports the task name, the
run-level connection, the `params` model's **type** and the host count — never the model's repr, because a
task's input model is exactly where a credential or a config payload lives. This is the same rule
`TaskOutputValidationError` follows on the output side. `run`/`arun` keep logging their kwargs verbatim, as
they always have.

**Return value**: an ordinary `AggregatedResult`. Each `Result.result` is an instance of the contract's
`output_model`, or the `Result` is failed. `failed`, `failed_hosts` and `raise_on_error()` behave exactly
as for `run` (FR-014).

`run`, `arun`, `close_connections`, `aclose_connections`, `filter`, `with_runner`, `with_processors`,
`__enter__` and `__exit__` are all **unchanged**.

---

## 4. `nornir.core.inventory` — one new attribute

```python
class InventoryElement(BaseAttributes):        # Host and Group
    preferred_connection: Optional[str]

class Defaults(BaseAttributes):
    preferred_connection: Optional[str]
```

- Added to `InventoryElement` and `Defaults`, **not** to `BaseAttributes` (`ConnectionOptions` inherits
  from it, where a preferred connection is meaningless).
- Included in `schema()` and `dict()` on both, so it round-trips through serialization (FR-013).
- Added to `Host.__getattribute__`'s inheritable-name tuple, so it inherits host → groups → defaults by
  the same machinery as `platform` and `hostname`. No new resolution code.
- On `Defaults.__init__` the parameter is **appended after `connection_options`**, because
  `Host.__init__` constructs its fallback `Defaults` with seven positional arguments and inserting earlier
  would silently shift them.
- Optional and `None` by default: an inventory that does not set it behaves exactly as today.

`SimpleInventory` reads it from the host, group and defaults YAML files. Existing inventory files remain
valid unchanged.

---

## 5. `nornir.core.exceptions` — new exceptions

```python
class TaskLibraryError(Exception): ...
class NoImplementationRegistered(TaskLibraryError): ...
class ImplementationColourMismatch(TaskLibraryError, NornirAsyncError): ...
class NoConnectionForHost(TaskLibraryError): ...
class TaskOutputValidationError(TaskLibraryError): ...
class TaskCoverageError(TaskLibraryError):
    uncovered: Dict[str, CoverageGap]
```

`ImplementationColourMismatch` inherits from the existing `NornirAsyncError` as well, so
`except NornirAsyncError` catches every colour-related problem in one place.

`NoImplementationRegistered` and `ImplementationColourMismatch` MUST be distinguishable **by class** — the
distinction is what SC-005 tests, and it must be assertable without matching message text.

Every message names the offending object and the corrective action (SC-012). See `data-model.md` §6 for the
required content of each, and the `CoverageGap` shape.

---

## Compatibility matrix

| Existing surface | Status |
|------------------|--------|
| `Nornir.run` / `Nornir.arun` | unchanged |
| `Nornir.close_connections` / `aclose_connections` | unchanged |
| `RunnerPlugin` / `AsyncRunnerPlugin` | unchanged |
| `ConnectionPlugin` / `AsyncConnectionPlugin` | unchanged |
| `Processor`, `InventoryPlugin`, `TransformFunction` | unchanged |
| `SyncTaskOnAsyncRunnerError` | **one additive keyword-only parameter**, `library_task`. Positional arguments and the existing message are unchanged, so every existing raise site and `except` clause keeps working; the parameter only lets `run_task` re-raise with a message naming `arun_task` instead of Nornir's private wrapper (T051). Additive, still MINOR. |
| `Task`, `Result`, `MultiResult`, `AggregatedResult` | unchanged |
| `Host` / `Group` / `Defaults` | one new optional attribute; all existing attributes and methods unchanged |
| `Config` | unchanged |
| `PluginRegister` and every existing register | unchanged (its shared-namespace wart is left as-is, deliberately — plan → Complexity Tracking) |
| `serial` / `threaded` / `async` entry points | unchanged |
| Existing inventory YAML files | valid unchanged |

**Semver verdict**: MINOR.
