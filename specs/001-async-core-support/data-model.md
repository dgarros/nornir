# Phase 1 Data Model: Async Support in the Nornir Core

**Feature**: `specs/001-async-core-support` | **Date**: 2026-07-25

This feature adds **no persisted data and no new data structures**. The PRD is explicit:
"Data / persistence: none." What follows is therefore a model of the *object surface* — which
existing types gain members, which are reused untouched, and what invariants hold across the sync and
async paths.

`Result`, `MultiResult`, `AggregatedResult`, `Inventory`, `Host` data, and `Config` are **reused
unchanged** (FR-005). No new fields, no new serialization, no schema.

---

## Entity changes

### `Task` — `nornir/core/task.py` (extended)

| Member | Kind | Signature | Phase |
|--------|------|-----------|-------|
| `start` | existing, refactored | `(host: Host) -> MultiResult` | 1 |
| `astart` | **new** | `async (host: Host) -> MultiResult` | 1 |
| `run` | existing, unchanged | `(task: Callable[..., Any], **kwargs: Any) -> MultiResult` | — |
| `arun` | **new** | `async (task: Callable[..., Any], **kwargs: Any) -> MultiResult` | 1 |
| `_start_before` | **new** private | `(host: Host) -> None` | 1 |
| `_start_result` | **new** private | `(r: Any, host: Host) -> Result` | 1 |
| `_start_exception` | **new** private | `(e: Exception, host: Host) -> Result` | 1 |
| `_start_after` | **new** private | `(r: Result, host: Host) -> MultiResult` | 1 |

No new instance attributes. `self.task`, `self.host`, `self.params`, `self.results`,
`self.parent_task`, `self.processors`, `self.severity_level`, `self.global_dry_run` are all unchanged,
and `copy()` is unchanged — a `Task` does not know or record its own colour.

**Invariants**:

- `astart(host)` and `start(host)` produce a `MultiResult` that is indistinguishable in type, ordering
  (`results.insert(0, r)` — own result first), `name`, `severity_level` defaulting, `failed` flag, and
  `exception` content. This is the mechanical basis of SC-002.
- `arun` raises `NornirSubTaskError` on subtask failure exactly as `run` does, so grouped-task
  short-circuiting behaves identically.
- The four `_start_*` helpers contain **all** of the semantics; `start`/`astart` contribute only the
  call and the `await`. Any change to failure handling must land in a helper, not in one of the two
  public methods.

### `Nornir` — `nornir/core/__init__.py` (extended)

| Member | Kind | Signature | Phase |
|--------|------|-----------|-------|
| `run` | existing, refactored | unchanged signature | 3 |
| `arun` | **new** | `async (task, raise_on_error=None, on_good=True, on_failed=False, name=None, **kwargs) -> AggregatedResult` | 3 |
| `close_connections` | existing, unchanged | `(on_good=True, on_failed=False) -> None` | — |
| `aclose_connections` | **new** | `async (on_good=True, on_failed=False) -> None` | 3 |
| `_prepare_run` | **new** private | `(...) -> tuple[Task, list[Host]]` | 3 |
| `_finalize_run` | **new** private | `(run_task, result, raise_on_error) -> AggregatedResult` | 3 |

`arun` mirrors `run`'s signature **exactly** — same parameter names, same defaults, same return type.
No new class: `arun` is a method on the same `Nornir` object (PRD: "not a new class"). `Nornir` gains
no new attributes, so `_clone_parameters`, `with_runner`, `with_processors`, `filter`, and pickling
are untouched.

**Invariants**:

- `run` and `arun` are semantically identical apart from concurrency: same `Task` construction, same
  `run_on` host selection, same `raise_on_error` resolution, same `data.failed_hosts` update, same
  `task_started`/`task_completed` dispatch. Guaranteed structurally — both call the same two helpers.
- `arun` on a runner with no `arun` method raises a clear error, never `AttributeError`.

### `RunnerPlugin` — `nornir/core/plugins/runners.py` (unchanged) + `AsyncRunnerPlugin` (new)

`RunnerPlugin` is **not modified** — same reasoning as the connection protocol (see below). A sibling
protocol describes the async capability:

| Protocol | Members |
|----------|---------|
| `RunnerPlugin` (existing, untouched) | `__init__`, `run(task, hosts) -> AggregatedResult` |
| `AsyncRunnerPlugin` (**new**) | `__init__`, `run(task, hosts) -> AggregatedResult`, `arun(task, hosts) -> AggregatedResult` (async) |

`AsyncRunnerPlugin` is a superset, so anything satisfying it also satisfies `RunnerPlugin` — which is
what lets `Nornir._runner` stay typed as `RunnerPlugin` with no signature change (FR-011).

### `AsyncRunner` — `nornir/plugins/runners/__init__.py` (new)

| Member | Signature |
|--------|-----------|
| `__init__` | `(num_workers: int = 20) -> None` |
| `num_workers` | `int` attribute |
| `run` | `(task: Task, hosts: list[Host]) -> AggregatedResult` — sync; owns a loop via `asyncio.run` |
| `arun` | `async (task: Task, hosts: list[Host]) -> AggregatedResult` — the real implementation |

**Invariants**:

- Holds **no** loop-bound state. The `asyncio.Semaphore` is constructed inside `arun`, never in
  `__init__`, so one runner instance is safely reusable across separate `asyncio.run()` calls and
  across loops. Mirrors `ThreadedRunner`, which builds a fresh executor per `run`.
- `run()` raises rather than executing when a loop is already running in the calling thread.
- At most `num_workers` host executions are in flight at any instant (SC-005).
- `result[host.name]` is populated for **every** host in `hosts`, whether it succeeded or failed.

### `ConnectionPlugin` (unchanged) + `AsyncConnectionPlugin` (new) — `nornir/core/plugins/connections.py`

| Protocol | Members | Phase |
|----------|---------|-------|
| `ConnectionPlugin` (existing, **byte-for-byte unchanged**) | `open(...)`, `close()`, `connection` property | — |
| `AsyncConnectionPlugin` (**new**) | `aopen(...)` (async, same parameters as `open`), `aclose()` (async), `connection` property | 2 |

`aopen` takes the identical parameter list as `open` — `hostname`, `username`, `password`, `port`,
`platform`, `extras`, `configuration` — so the inventory-resolution code path is shared verbatim.

Both protocols register through the **same** `ConnectionPluginRegister` (the existing
`nornir.plugins.connections` entry-point group). There is one registry and one config surface; a
plugin may implement one protocol or both.

**Why not optional members on `ConnectionPlugin`**: `typing.Protocol` has no optional members —
adding `aopen`/`aclose` there makes them required for structural conformance and breaks every
existing sync plugin under mypy, violating FR-004's own "without breaking existing sync plugins" and
Constitution VI. See research.md D7.

### `Host` — `nornir/core/inventory.py` (extended)

| Member | Kind | Signature | Phase |
|--------|------|-----------|-------|
| `get_connection` | existing, unchanged | `(connection: str, configuration: Config) -> Any` | — |
| `aget_connection` | **new** | `async (connection: str, configuration: Config) -> Any` | 2 |
| `open_connection` | existing, unchanged | `(...) -> ConnectionPlugin` | — |
| `aopen_connection` | **new** | `async (...) -> AsyncConnectionPlugin` — same parameters as `open_connection` | 2 |
| `close_connection` | existing, unchanged | `(connection: str) -> None` | — |
| `aclose_connection` | **new** | `async (connection: str) -> None` | 2 |
| `close_connections` | existing, unchanged | `() -> None` | — |
| `aclose_connections` | **new** | `async () -> None` | 2 |

**No new attributes.** `self.connections: Dict[str, ConnectionPlugin]` is widened in type only, to
`Dict[str, ConnectionPlugin | AsyncConnectionPlugin]`, and holds either kind in the same dict.

`get_connection_parameters` and `_get_connection_options_recursively` are **reused unchanged** — all
inventory resolution (host → group → defaults precedence for hostname/port/username/password/
platform/extras) is colour-blind. The only difference in the async path is
`await conn_obj.aopen(...)` in place of `conn_obj.open(...)`.

**Invariants**:

- One connection cache. Opening `"x"` sync then async still raises `ConnectionAlreadyOpen("x")`;
  closing an unopened connection still raises `ConnectionNotOpen`. Semantics carry over free.
- `aget_connection` on a sync-only plugin raises a clear error naming the plugin, not `AttributeError`.
- `aclose_connections` awaits `aclose()` on async plugins; a mixed cache is closed correctly
  regardless of the mix.

### `Processor` — `nornir/core/processor.py` (**unchanged**)

No async hook variants. Phase 4 is deferred (FR-014). Processor hooks are called from inside
`Task.astart` via the existing synchronous `Processors` dispatch, so a blocking hook stalls the loop —
documented as a contract, not enforced.

### `AsyncEcho` — `nornir/plugins/connections/echo.py` (new, reference)

The reference async connection plugin (FR-006). Implements `AsyncConnectionPlugin` over
`asyncio.open_connection` against a TCP echo endpoint. Registered as `async_echo`. Stdlib only — no
asyncssh, no httpx (research.md D8).

| Member | Signature |
|--------|-----------|
| `aopen` | `async (hostname, username, password, port, platform, extras=None, configuration=None) -> None` |
| `aclose` | `async () -> None` |
| `connection` | property returning the reader/writer pair wrapper |

---

## New exceptions — `nornir/core/exceptions.py`

All inherit from `Exception` and are additive. Each message must be actionable without reading Nornir
source (SC-008).

| Exception | Raised when | Message must name |
|-----------|-------------|-------------------|
| `NornirAsyncError` | (base class for the below) | — |
| `RunnerInEventLoopError` | `AsyncRunner.run()` called from a thread with a running loop | `nr.arun()` as the fix |
| `SyncTaskOnAsyncRunnerError` | a non-coroutine task is submitted to `AsyncRunner` | the task name, and that `async def` is required |
| `AsyncTaskOnSyncRunnerError` | `Task.start` gets an awaitable back from the task | the task name, and `AsyncRunner` / `arun()` |
| `RunnerNotAsyncError` | `Nornir.arun()` called with a runner that has no `arun` | the configured runner, and `AsyncRunner` |
| `ConnectionNotAsync` | `Host.aget_connection` names a sync-only connection plugin | the connection name, and that `aopen` is missing |

`ConnectionNotAsync` sits alongside the existing `ConnectionAlreadyOpen` / `ConnectionNotOpen` under
`ConnectionException` for consistency with the existing connection error family.

---

## Configuration surface — `nornir/core/configuration.py` (**unchanged**)

No code change. The async runner is reached through the existing generic mechanism:

```yaml
runner:
  plugin: async
  options:
    num_workers: 100
```

`RunnerConfig.plugin` is a free-form string resolved against the entry-point registry, and `options`
is passed straight to the plugin constructor (`init_nornir.py:load_runner`). `NORNIR_RUNNER_PLUGIN`
and `NORNIR_RUNNER_OPTIONS` env vars work unchanged.

---

## Entry points — `pyproject.toml`

```toml
[project.entry-points."nornir.plugins.runners"]
serial = "nornir.plugins.runners:SerialRunner"
threaded = "nornir.plugins.runners:ThreadedRunner"
async = "nornir.plugins.runners:AsyncRunner"           # new

[project.entry-points."nornir.plugins.connections"]    # new group in this project
async_echo = "nornir.plugins.connections.echo:AsyncEcho"
```

Note: the project currently declares **no** `nornir.plugins.connections` entry points — the group is
consumed but never populated in-tree. The reference plugin introduces the first one, so the group
block itself is new. `tests/core/test_registered_plugins.py` asserts on the registered set and must
be updated accordingly.

---

## Cross-path equivalence contract

The single most important invariant, and the thing SC-002 tests:

> For a given inventory, a sync task run via `ThreadedRunner` and its `async def` twin run via
> `AsyncRunner` produce `AggregatedResult` objects with the same keys, the same per-host
> `MultiResult` length and ordering, the same `failed` / `changed` flags, the same `name` values, and
> the same `severity_level` values.

Only the exception *instances* and traceback strings differ, since those come from user code.
