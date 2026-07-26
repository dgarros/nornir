# Public API Contract: Async Support in the Nornir Core

**Feature**: `specs/001-async-core-support` | **Date**: 2026-07-25

Nornir is a library, so its "interface contract" is the public Python surface: everything importable
from `nornir` without a leading underscore, plus the plugin protocols (Constitution VI).

**Every entry below is additive.** No existing signature, protocol member, default value, or
entry-point name changes. The release is a **MINOR** version (FR-011).

Signatures use `from __future__`-free 3.10-compatible syntax, matching the existing codebase style
(`Optional[X]`, `List[X]`, `Dict[K, V]`).

---

## 1. `nornir.core.plugins.runners`

### `AsyncRunnerPlugin` — new protocol

```python
class AsyncRunnerPlugin(Protocol):
    def __init__(self, *args: Any, **kwargs: Any) -> None: ...

    def run(self, task: Task, hosts: List[Host]) -> AggregatedResult:
        """Synchronous entrypoint. Owns an event loop; MUST raise if one is already running."""

    async def arun(self, task: Task, hosts: List[Host]) -> AggregatedResult:
        """Asynchronous entrypoint. Awaited by Nornir.arun; assumes a running loop."""
```

`RunnerPlugin` is **unchanged**. `AsyncRunnerPlugin` is a structural superset of it, so every
`AsyncRunnerPlugin` is also a valid `RunnerPlugin` and `Nornir._runner: RunnerPlugin` needs no
retyping.

**Conformance requirements for third-party async runners**:

| # | Requirement |
|---|---|
| R1 | `arun` MUST return an `AggregatedResult` with one entry per host in `hosts`, keyed by `host.name`. |
| R2 | `arun` MUST use `task.copy().astart(host)` per host — never share one `Task` instance across hosts. |
| R3 | `run` MUST raise `RunnerInEventLoopError` when `asyncio.get_running_loop()` succeeds. It MUST NOT nest, patch, or replace the caller's loop. |
| R4 | Loop-bound state (semaphores, queues, locks) MUST be created inside `arun`, not in `__init__`. |
| R5 | Cancellation of the `arun` await MUST propagate to in-flight host executions. |
| R6 | If `run` owns a loop, it MUST NOT leave async connections bound to that loop when it returns. |

---

## 2. `nornir.plugins.runners`

### `AsyncRunner` — new reference implementation

```python
class AsyncRunner:
    """
    AsyncRunner runs an async def task over each host using asyncio, with concurrency
    bounded by a semaphore.

    Arguments:
        num_workers: maximum number of hosts executing concurrently
    """

    def __init__(self, num_workers: int = 20) -> None: ...

    def run(self, task: Task, hosts: List[Host]) -> AggregatedResult: ...

    async def arun(self, task: Task, hosts: List[Host]) -> AggregatedResult: ...
```

**Contract**:

| Aspect | Guarantee |
|--------|-----------|
| Default `num_workers` | `20` — identical to `ThreadedRunner` (FR-008) |
| Concurrency bound | at most `num_workers` host executions in flight at any instant (SC-005) |
| Threads | no per-host OS thread is created (SC-006) |
| Task colour | task MUST be a coroutine function; otherwise `SyncTaskOnAsyncRunnerError` is raised **before** any host runs |
| Per-host failure | isolated — a raising host yields a failed `Result`, every other host still completes |
| Reuse | one instance is safely reusable across separate `asyncio.run()` calls |
| Selection by name | `async`, via the `nornir.plugins.runners` entry point |
| Connection lifetime | `run()` closes async connections opened during the run before its loop is torn down (FR-015). `arun()` does not — its caller owns the loop, and cross-call connection reuse is supported there. |
| Observability | effective `num_workers` logged at `debug` on `arun` entry (FR-017) |

**Config selection**:

```yaml
runner:
  plugin: async
  options:
    num_workers: 100
```

Equivalent env vars: `NORNIR_RUNNER_PLUGIN=async`,
`NORNIR_RUNNER_OPTIONS='{"num_workers": 100}'`. Both already supported generically — no config code
changes.

---

## 3. `nornir.core.task.Task`

### New members

```python
async def astart(self, host: "Host") -> "MultiResult":
    """
    Async counterpart of start(). Awaits the task function.
    Behaviourally identical to start() in every respect except the await.
    """

async def arun(self, task: Callable[..., Any], **kwargs: Any) -> "MultiResult":
    """
    Async counterpart of run(): call an async subtask from within an async task.

        async def grouped_tasks(task):
            await task.arun(my_first_task)
            await task.arun(my_second_task)

        nr.with_runner(AsyncRunner()).run(grouped_tasks)

    Raises NornirSubTaskError if the subtask failed, exactly as run() does.
    """
```

### Changed behaviour on an existing member

`Task.start` gains one guard: if the task function returns an awaitable, the coroutine is closed and
`AsyncTaskOnSyncRunnerError` is raised.

**Previously**: the coroutine was wrapped as `Result(result=<coroutine object ...>)`, the run reported
success with a meaningless result, and Python emitted
`RuntimeWarning: coroutine '...' was never awaited`.

**This is the only behavioural change to the sync path in the whole feature.** It converts a
silently-wrong outcome into a clear error and affects no input that previously worked (FR-009).

### Helper — new public function

```python
def is_async_task(fn: Callable[..., Any]) -> bool:
    """True if fn is a coroutine function, including callable objects with async __call__."""
```

---

## 4. `nornir.core.Nornir`

### New members (Phase 3)

```python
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
    Async counterpart of run(). Call this from inside a running event loop.

    Identical to run() in every respect except that it awaits the runner's async path
    instead of driving a loop itself.

    Raises:
        RunnerNotAsyncError: if the configured runner has no arun method
        NornirExecutionError: as run() does, when raise_on_error applies
    """

async def aclose_connections(self, on_good: bool = True, on_failed: bool = False) -> None:
    """Async counterpart of close_connections()."""
```

`arun`'s signature is byte-for-byte the same as `run`'s. `run` itself is **unchanged** — same
signature, same behaviour, same exceptions (FR-002).

### Changed behaviour on an existing member (Phase 1)

`Nornir.close_connections` keeps its exact signature and return type, but builds an `async def` inner
task when the configured runner exposes `arun`:

```python
def close_connections(self, on_good: bool = True, on_failed: bool = False) -> None:
    if hasattr(self.runner, "arun"):
        async def close(task: Task) -> None:
            await task.host.aclose_connections()
    else:
        def close(task: Task) -> None:
            task.host.close_connections()
    self.run(task=close, on_good=on_good, on_failed=on_failed)
```

**Why this is required, not cosmetic**: the inner task was unconditionally sync, so under `AsyncRunner`
the FR-009 colour check would reject Nornir's own housekeeping and `with nornir_object:` would raise on
exit for every async user (FR-016, research.md D12). `__exit__` is untouched.

**The rule this establishes**: FR-009's colour check constrains *user* tasks. Nornir's internal tasks
adapt to the configured runner. Ships in **Phase 1**, alongside `AsyncRunner` itself.

**Guarantee for FR-003 / SC-003**: while `await nr.arun(...)` is in flight, other coroutines on the
caller's loop continue to be scheduled.

---

## 5. `nornir.core.plugins.connections` (Phase 2)

### `AsyncConnectionPlugin` — new protocol

```python
class AsyncConnectionPlugin(Protocol):
    async def aopen(
        self,
        hostname: Optional[str],
        username: Optional[str],
        password: Optional[str],
        port: Optional[int],
        platform: Optional[str],
        extras: Optional[Dict[str, Any]] = None,
        configuration: Optional[Config] = None,
    ) -> None:
        """
        Connect to the device and populate the attribute `connection` with the
        underlying connection.
        """

    async def aclose(self) -> None:
        """Close the connection with the device"""

    @property
    def connection(self) -> Any:
        """Established connection"""
```

`aopen`'s parameters are identical to `ConnectionPlugin.open`'s, in the same order — so
`Host.aopen_connection` reuses the existing inventory-resolution code verbatim.

**`ConnectionPlugin` is unchanged.** The async members are optional in the sense that they live in an
opt-in sibling protocol; `Protocol` cannot express an optional member, and adding these to
`ConnectionPlugin` would break every existing sync plugin under mypy (research.md D7).

**Registration**: both kinds register through the existing `ConnectionPluginRegister` /
`nornir.plugins.connections` entry-point group. No new registry, no config change.

**Conformance requirements**:

| # | Requirement |
|---|---|
| C1 | `aopen` MUST populate `self.connection` before returning. |
| C2 | `aclose` MUST be idempotent-safe when called once after a successful `aopen`. |
| C3 | A plugin MAY implement both protocols; `Host` picks the path the caller asked for and does not silently fall back across colours. |
| C4 | `aopen` MUST NOT block the event loop. |

---

## 6. `nornir.core.inventory.Host` (Phase 2)

```python
async def aget_connection(self, connection: str, configuration: Config) -> Any: ...

async def aopen_connection(
    self,
    connection: str,
    configuration: Config,
    hostname: Optional[str] = None,
    username: Optional[str] = None,
    password: Optional[str] = None,
    port: Optional[int] = None,
    platform: Optional[str] = None,
    extras: Optional[Dict[str, Any]] = None,
    default_to_host_attributes: bool = True,
) -> AsyncConnectionPlugin: ...

async def aclose_connection(self, connection: str) -> None: ...

async def aclose_connections(self) -> None: ...
```

Each mirrors its sync counterpart's signature exactly. Shared semantics preserved:

- `aget_connection` returns a cached connection if present, else opens one with resolved parameters.
- `aopen_connection` raises `ConnectionAlreadyOpen` if the name is already in `self.connections` —
  one cache shared with the sync path, so colour does not create a second namespace.
- `aclose_connection` raises `ConnectionNotOpen` if the name is absent.
- Inventory precedence for hostname/port/username/password/platform/extras (host → groups →
  defaults) is the existing code path, unchanged.
- `aget_connection` on a plugin lacking `aopen` raises `ConnectionNotAsync`.

---

## 7. `nornir.plugins.connections.echo.AsyncEcho` (Phase 2, reference)

```python
class AsyncEcho:
    """
    Reference async connection plugin. Opens a TCP connection with
    asyncio.open_connection and echoes lines. Stdlib only.

    Registered as: async_echo
    """

    async def aopen(self, hostname, username, password, port, platform,
                    extras=None, configuration=None) -> None: ...

    async def aclose(self) -> None: ...

    @property
    def connection(self) -> Any: ...
```

Exists to satisfy FR-006 and SC-004: a plugin author copies this file's shape. Not a production
transport — real transports live in external packages.

---

## 8. `nornir.core.exceptions` — new exceptions

```python
class NornirAsyncError(Exception): ...
class RunnerInEventLoopError(NornirAsyncError): ...
class SyncTaskOnAsyncRunnerError(NornirAsyncError): ...
class AsyncTaskOnSyncRunnerError(NornirAsyncError): ...
class RunnerNotAsyncError(NornirAsyncError): ...
class ConnectionNotAsync(ConnectionException): ...
class ConnectionLoopMismatchError(ConnectionException): ...
```

Every message MUST name the offending object *and* the corrective action (SC-008). For example:

> `RunnerInEventLoopError: nr.run() cannot be called from inside a running event loop because
> AsyncRunner drives its own loop. Use 'await nr.arun(...)' instead.`

---

## Compatibility matrix

| Existing surface | Status |
|------------------|--------|
| `Nornir.run` signature and behaviour | unchanged (FR-002) |
| `RunnerPlugin` protocol | unchanged |
| `ConnectionPlugin` protocol | unchanged (FR-004) |
| `Processor` protocol | unchanged (Phase 4 deferred, FR-014) |
| `InventoryPlugin`, `TransformFunction` protocols | unchanged |
| `Result`, `MultiResult`, `AggregatedResult` | unchanged (FR-005) |
| `Inventory`, `Host` data attributes, `Config` | unchanged (FR-005) |
| `SerialRunner`, `ThreadedRunner` | unchanged |
| `serial` / `threaded` entry points | unchanged |
| `Task.start` | one new guard, previously-broken input only |
| `Nornir.close_connections` | signature unchanged; inner task adapts to the runner's colour (FR-016) |
| `Nornir.__enter__` / `__exit__` | unchanged |

**Semver verdict**: MINOR.
