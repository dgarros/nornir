# Data Model: Task Library

**Feature**: `specs/002-task-library` | **Date**: 2026-07-26

There is no datastore. "Data model" here means the in-memory entities, the registry key, the resolution
algorithm, and the shape of what errors carry. Signatures use 3.10-compatible syntax matching the existing
codebase style (`Optional[X]`, `Dict[K, V]`, `List[X]`).

---

## 1. `TaskDefinition` — the contract

The named unit an implementation is written against. Colour-neutral (FR-001).

```python
InputT = TypeVar("InputT")
OutputT = TypeVar("OutputT")


class TaskDefinition(Generic[InputT, OutputT]):
    """A named task contract: what it is called, what it takes, what it returns."""

    def __init__(
        self,
        name: str,
        input_model: Type[InputT],
        output_model: Type[OutputT],
    ) -> None: ...

    @property
    def name(self) -> str: ...

    @property
    def input_model(self) -> Type[InputT]: ...

    @property
    def output_model(self) -> Type[OutputT]: ...
```

| Field | Type | Notes |
|-------|------|-------|
| `name` | `str` | The registry name. Must be non-empty. Free-form; not namespaced by core. |
| `input_model` | `Type[InputT]` | Checked with `isinstance` against the `params` instance the caller passes (FR-007). Core never constructs it — the caller does, so field validation happens at the caller's own line. |
| `output_model` | `Type[OutputT]` | Checked with `isinstance` against what an implementation returns (FR-010, research D6). |

**Generic on purpose, but asymmetrically.** `InputT` is a static guarantee:
`TaskDefinition[GetConfigInput, GetConfigOutput]` handed to `run_task` is what makes mypy check the `params`
argument at the call site. `OutputT` is a runtime one: it types `output_model`, which is what core
`isinstance`-checks each payload against (FR-010). It does **not** reach the return type — the return is a
plain `AggregatedResult` (clarification D1) and `Result.result` is `Any` to a type checker. "Typed on both
ends", as the PRD's user story 2 puts it, means *checked* on both ends: statically on the input, at runtime
on the output. See `contracts/public-api.md` §3 for the promise stated in full.

**What a model must provide** (research D5) — core requires exactly two capabilities and imports no model
library:

1. Constructing the model raises when given invalid data. Core never calls the constructor; the caller
   does for input, the implementation does for output.
2. `isinstance(value, Model)` is meaningful. This is the check core performs, on both ends.

A stdlib `@dataclass` and a Pydantic `BaseModel` both satisfy these unmodified. `TypedDict` does **not**
(it is not a runtime class and fails `isinstance`), and is therefore not supported — stated in the
documentation rather than enforced, because enforcing it would mean core inspecting model internals.

---

## 2. Implementation protocols — sibling, one per colour

Two Protocols, not one with optional members (research D7, mirroring
`ConnectionPlugin`/`AsyncConnectionPlugin`).

```python
# Protocol type parameters must be variance-correct: contravariant where they appear as a
# parameter, covariant where they appear as a return. Reusing the invariant InputT/OutputT of
# §1 here is a type error ("invariant type variable used in protocol where contravariant one is
# expected"), caught by mypy during implementation.
InputT_contra = TypeVar("InputT_contra", contravariant=True)
OutputT_co = TypeVar("OutputT_co", covariant=True)


class TaskImplementation(Protocol[InputT_contra, OutputT_co]):
    def __call__(self, task: Task, params: InputT_contra) -> OutputT_co:
        """Run the operation against task.host and return an output_model instance."""


class AsyncTaskImplementation(Protocol[InputT_contra, OutputT_co]):
    async def __call__(self, task: Task, params: InputT_contra) -> OutputT_co:
        """Async counterpart. Must not block the event loop."""
```

The parameter list is identical in both colours, in the same order, so an author porting an
implementation from one colour to the other changes `def` to `async def` and adds `await` — nothing else.

**Conformance requirements** for implementation authors:

| # | Requirement |
|---|-------------|
| I1 | MUST return an instance of the contract's `output_model`. Returning a mapping is not accepted (research D6). |
| I2 | MUST obtain its transport through `task.host.get_connection(...)` (sync) or `await task.host.aget_connection(...)` (async). MUST NOT open connections by other means (FR-016). |
| I3 | MUST NOT hold loop-bound state (semaphores, locks, queues, cached connections) across calls (FR-016). |
| I4 | An async implementation MUST NOT block the event loop. |
| I5 | MUST let connection-colour and loop-binding errors propagate unwrapped (FR-017). |
| I6 | MAY raise any exception to fail its host; it becomes a failed `Result` through the normal path (research D8). |

### Registration metadata

An implementation self-describes its identity (research D4). The decorator attaches three attributes to
the callable and returns it unchanged, so the function stays directly callable and directly testable:

```python
def implements(
    task: Union[str, TaskDefinition[Any, Any]],
    *,
    platform: str,
    connection: str,
) -> Callable[[F], F]:
    """Attach task_name / platform / connection to an implementation."""
```

| Attribute | Type | Set from |
|-----------|------|----------|
| `nornir_task_name` | `str` | `task` (its `.name` if a `TaskDefinition` was passed) |
| `nornir_platform` | `str` | `platform` |
| `nornir_connection` | `str` | `connection` |

Colour is **not** among them — it is derived at registration from the callable itself (FR-003, research
D2). Prefixed names avoid colliding with attributes on an arbitrary callable object.

---

## 3. `TaskRegister` — the registry

```python
ImplementationKey = Tuple[str, str, str, bool]   # (name, platform, connection, is_async)


class TaskRegister:
    def __init__(self, entry_point: str) -> None:
        self._entry_point = entry_point
        self._available: Dict[ImplementationKey, Callable[..., Any]] = {}
        self._definitions: Dict[str, TaskDefinition[Any, Any]] = {}
```

**Instance-level storage, deliberately** (research D1): `PluginRegister` declares `available` as a *class*
attribute, so every register in the process shares one namespace — verified, and the reason `TaskRegister`
is a new class rather than a `PluginRegister` instantiation.

| Member | Purpose |
|--------|---------|
| `register_task(definition)` | Register a contract by name. Conflict → `PluginAlreadyRegistered`. |
| `get_task(name)` | Fetch a contract. Missing → `PluginNotRegistered` (FR-020). |
| `register(implementation, name=None)` | Register one implementation, reading its self-describing attributes and deriving colour. `name` is a human label used in conflict messages only. |
| `deregister(key)` / `deregister_all()` | Mirrors `PluginRegister`. `deregister_all` clears both dicts — essential for test isolation. |
| `get_implementation(name, platform, connection, is_async)` | Exact lookup. Returns `None` on miss; the caller decides which of the two gap exceptions applies (research D9). |
| `has_any_colour(name, platform, connection)` | `True` if either colour is registered. This is what distinguishes the two gap kinds. |
| `auto_register()` | Load the `nornir.tasks` entry-point group. A target may be one implementation or a list of them. |

**Conflict semantics** (FR-002, spec Edge Cases):

| Situation | Outcome |
|-----------|---------|
| Same `(name, platform, connection, is_async)`, different implementation | `PluginAlreadyRegistered` |
| Same key, *identical* object re-registered | Silently accepted, matching `PluginRegister` |
| Same `(name, platform, connection)`, **different colours** | Both registered — this is the supported way to ship both |
| Implementation missing a self-describing attribute | `ValueError` at registration, naming the missing attribute and `@implements` |

**A task name and a plugin name may coincide.** Because storage is instance-level, registering a task
called `threaded` does not collide with the `threaded` runner. This is asserted by a test so that a future
refactor onto `PluginRegister` fails loudly (plan → Risks).

---

## 4. Resolution

Per host, in this order. Steps 1–2 are the connection precedence chain (FR-009); step 3 is dispatch
(FR-008).

```text
1. connection = run-level `connection` argument, if given
2.            else host.preferred_connection          (inherited: host → groups → defaults)
3.            else  → raise NoConnectionForHost
4. impl = registry.get_implementation(name, host.platform, connection, required_colour)
5. if impl is None:
6.     if registry.has_any_colour(name, host.platform, connection):
7.          → raise ImplementationColourMismatch
8.     else → raise NoImplementationRegistered   (message lists what IS registered)
9. log.debug(task, host, platform, connection, colour, impl)   # FR-025
```

Step 9 exists because the single most useful fact when dispatch surprises someone is *which*
implementation was chosen, and without it the only way to find out is reading Nornir's source. Mirrors the
async runner's requirement to log its effective worker count.

`required_colour` comes from the entry point the caller used, never from the registry (FR-006).

`host.platform` resolves through the existing `Host.__getattribute__` inheritance, so a platform set on a
group works with no extra code. A host whose resolved `platform` is `None` cannot match any key and takes
the step-8 branch; the message names the missing platform explicitly rather than reporting a phantom
`None` platform.

**One resolution function, three callers**: the sync wrapper, the async wrapper, and preflight all call
it. Preflight catches instead of propagating (FR-012, FR-018), which is why resolution raises rather than
returning a result object — one code path, two consumption styles.

---

## 5. Wrapper tasks

Built once per run, one colour each, chosen by entry point (research D10, FR-015).

```python
# run_task builds this
def _library_task(task: Task, *, definition, connection, params) -> Any:
    impl = _resolve(task.host, definition.name, connection, is_async=False)
    result = impl(task, params)
    return _validate_output(definition, result)

# arun_task builds this
async def _alibrary_task(task: Task, *, definition, connection, params) -> Any:
    impl = _resolve(task.host, definition.name, connection, is_async=True)
    result = await impl(task, params)
    return _validate_output(definition, result)
```

`_validate_output` raises `TaskOutputValidationError` when `isinstance` fails, which the existing
`_start_exception` path turns into that host's failed `Result` (FR-010, research D8).

`params` is the caller's own model instance, type-checked once before dispatch (FR-007, research D11). The
wrapper does no input work at all, and passes the instance straight through to the implementation.

The wrapper is a plain module-level function with keyword parameters supplied through `Task.params`, so it
behaves like any other task: `Task.copy()` works, `pdb` steps into the implementation from one frame up,
and the traceback names real user code (Constitution I).

---

## 6. Exceptions

```python
class TaskLibraryError(Exception): ...

class NoImplementationRegistered(TaskLibraryError): ...

class ImplementationColourMismatch(TaskLibraryError, NornirAsyncError): ...

class NoConnectionForHost(TaskLibraryError): ...

class TaskOutputValidationError(TaskLibraryError): ...

class TaskCoverageError(TaskLibraryError): ...
```

`ImplementationColourMismatch` inherits from **both** `TaskLibraryError` and the existing
`NornirAsyncError`, so `except NornirAsyncError` catches every colour problem in one place — the pattern
the async feature established (research D9).

Every message names the offending object *and* the corrective action (SC-012), following the async
feature's SC-008 precedent. Required content:

| Exception | Message must contain |
|-----------|---------------------|
| `NoImplementationRegistered` | host name, task name, resolved platform, resolved connection, that nothing is registered for that combination in **any** colour, **and the list of `(platform, connection, colour)` triples that ARE registered for this task name** |
| `ImplementationColourMismatch` | host name, task name, platform, connection, the colour that **is** available, the colour that was needed, and both corrective actions: use the other entry point, or install an implementation of the needed colour |
| `NoConnectionForHost` | host name, and that neither a run-level `connection` nor an inherited `preferred_connection` was found |
| `TaskOutputValidationError` | host name, task name, expected output model, actual type received |
| `TaskCoverageError` | the count and names of uncovered hosts, plus the per-host reason (below) |

The first two must be distinguishable **by class**, not by message text, so SC-005 is assertable without
string matching.

**`TaskOutputValidationError` names the received *type*, never the received *value*.** An implementation is
free to put device output in its return value, so echoing the value into an exception message — which lands
in logs — would leak device configuration on a validation failure. The type alone is what diagnoses the
bug.

**Listing what is registered** (`NoImplementationRegistered`) is why the registry needs a per-name scan.
The flat dict of research D3 makes this a filtered `keys()` walk, cheap and only executed on the failure
path. This is deliberately *not* a public introspection API — discovery tooling is out of scope — but it
answers, at the moment of confusion, the question that tooling would exist to answer.

### `TaskCoverageError` payload

Preflight's structured map (FR-018, spec Clarifications D5) — one exception that serves both the "just
tell me" and "let me inspect" readings:

```python
class TaskCoverageError(TaskLibraryError):
    uncovered: Dict[str, CoverageGap]     # host name → why it is uncovered
```

```python
@dataclass(frozen=True)
class CoverageGap:
    host: str
    platform: Optional[str]
    connection: Optional[str]
    kind: str            # "not_registered" | "wrong_colour" | "no_connection"
    available_colour: Optional[str]   # set only when kind == "wrong_colour"
```

`kind` is a `str` with three documented values rather than an enum: it is data on an exception a caller
reads and prints, and an enum would put a new public type into the API surface for three constants.

---

## 7. `preferred_connection` on the inventory

Research D12. One new optional attribute, threaded through the existing inheritance machinery.

| Location | Change |
|----------|--------|
| `InventoryElement.__slots__` / `__init__` / `schema()` / `dict()` | add `preferred_connection: Optional[str] = None` — covers both `Host` and `Group` |
| `Defaults.__slots__` / `__init__` / `schema()` / `dict()` | same, with the parameter **appended after `connection_options`** |
| `Host.__getattribute__` | add `"preferred_connection"` to the inheritable-name tuple |
| `SimpleInventory._get_inventory_element` / `_get_defaults` | read `data.get("preferred_connection")` |

**Not** added to `BaseAttributes`: `ConnectionOptions` inherits from it, and a per-connection "preferred
connection" is meaningless.

**Regression trap, verified in the source**: `Host.__init__` builds its fallback `Defaults` with seven
positional arguments — `Defaults(None, None, None, None, None, None, None)`. Inserting the new parameter
anywhere before `connection_options` silently shifts that call's meaning. It must be appended last, and a
test asserts a bare `Host`'s defaults are unshifted.

Inheritance and precedence come free from `Host.__getattribute__`: a `None` on the host falls through
`extended_groups()` and then to `defaults`, identically to `platform` and `hostname`. No new resolution
code, and US4's group/defaults acceptance scenarios are satisfied by the existing mechanism.

---

## 8. Entity relationships

```text
TaskDefinition (name, input_model, output_model)
   │  1
   │
   │  N            registered under (name, platform, connection, is_async)
   ├──────────────► TaskImplementation        (sync,  def)
   └──────────────► AsyncTaskImplementation   (async, async def)
                          │
TaskRegister ─────────────┘  owns both dicts, instance-level

Nornir.run_task  ──► sync wrapper  ──► existing runner.run   ──► AggregatedResult
Nornir.arun_task ──► async wrapper ──► existing runner.arun  ──► AggregatedResult
                          │
                          └─► Host.get_connection / aget_connection   (unchanged)

Host.preferred_connection ──inherits──► Group ──inherits──► Defaults
```

Nothing in this diagram replaces an existing entity. `Result`, `MultiResult`, `AggregatedResult`, `Task`,
`Inventory`, `Config`, the runner and the processors are all reused unchanged — the only change to an
existing type is the optional inventory attribute in §7.
