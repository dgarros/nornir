# Quickstart: Task Library

**Feature**: `specs/002-task-library` | **Date**: 2026-07-26

The end-to-end walkthrough this feature must make possible. Written as the acceptance narrative for the
design — every snippet corresponds to an acceptance scenario in [spec.md](./spec.md), and the
`docs/howto/task-library.ipynb` notebook is built from it.

---

## 1. Define a contract

A contract is a name, an input model, and an output model. Core imports no model library, so a stdlib
dataclass is enough:

```python
from dataclasses import dataclass
from nornir.core.tasks import TaskDefinition


@dataclass
class GetConfigInput:
    source: str = "running"


@dataclass
class GetConfigOutput:
    config: str
    source: str


get_config = TaskDefinition(
    name="get_config",
    input_model=GetConfigInput,
    output_model=GetConfigOutput,
)
```

Pydantic works identically if you prefer it — `TaskDefinition(input_model=MyPydanticModel, ...)`. Core
requires only that constructing the model rejects bad data and that `isinstance` is meaningful. Nornir does
not depend on Pydantic; that choice is yours.

## 2. Register implementations

A vendor package writes one function per `(platform, connection)` pair, in either colour:

```python
from nornir.core.task import Task
from nornir.core.tasks import implements


@implements(get_config, platform="ios", connection="napalm")
def get_config_ios(task: Task, params: GetConfigInput) -> GetConfigOutput:
    conn = task.host.get_connection("napalm", task.nornir.config)
    return GetConfigOutput(config=conn.get_config()[params.source], source=params.source)


@implements(get_config, platform="eos", connection="napalm")
def get_config_eos(task: Task, params: GetConfigInput) -> GetConfigOutput:
    conn = task.host.get_connection("napalm", task.nornir.config)
    return GetConfigOutput(config=conn.get_config()[params.source], source=params.source)


@implements(get_config, platform="eos", connection="napalm")
async def aget_config_eos(task: Task, params: GetConfigInput) -> GetConfigOutput:
    conn = await task.host.aget_connection("napalm", task.nornir.config)
    raw = await conn.get_config()
    return GetConfigOutput(config=raw[params.source], source=params.source)
```

The first two are sync, the third async. **You never say which** — colour is derived from the function
itself at registration, so a decorator typo cannot mis-file it.

Note the coverage this deliberately sets up, because the rest of the walkthrough depends on it: `ios` has a
**sync implementation only**, `eos` has **both colours**, and `junos` has none. Registering the same
`(platform, connection)` in two colours is not a conflict — it is how a package ships both.

Register them explicitly, or ship them through the entry point and have installation do it:

```python
from nornir.core.plugins.tasks import TaskPluginRegister

TaskPluginRegister.register_task(get_config)
TaskPluginRegister.register(get_config_ios)
TaskPluginRegister.register(get_config_eos)
TaskPluginRegister.register(aget_config_eos)
```

```toml
# in a vendor package's pyproject.toml — no calling-code change on install
[project.entry-points."nornir.tasks"]
my_vendor = "nornir_myvendor.tasks:IMPLEMENTATIONS"
```

## 3. Run it across a mixed fleet — sync

```python
from nornir import InitNornir

nr = InitNornir(config_file="config.yaml")          # threaded runner

results = nr.run_task(get_config, GetConfigInput(source="running"), connection="napalm")

for host, result in results.items():
    if result.failed:
        print(f"{host}: {result.exception}")        # the actionable message
    else:
        cfg = result[0].result                      # a GetConfigOutput instance
        print(f"{host}: {len(cfg.config)} bytes from {cfg.source}")
```

One call, two platforms, zero `if host.platform == ...`. An ordinary `AggregatedResult` comes back, so
`results.failed`, `results.failed_hosts` and `results.raise_on_error()` all behave as they always have.

Input goes in as **one constructed model instance**, not loose keyword arguments — `run_task` has keyword
parameters of its own (`name`, `connection`, `on_missing`, ...), and `**kwargs` would make an input field
called `name` permanently unreachable. It also means `GetConfigInput(source="runnign")` fails on the line
that wrote the typo, with your model's own error, before Nornir sees it.

Read the message off `result.exception`, not `result.result`. Nornir's existing failure path stores the
formatted **traceback** in `result.result` for any exception that is not a subtask error — that is
pre-existing behaviour shared with `nr.run()`, not something the task library changes. The exception object
is where the actionable message lives.

The `junos` host in this inventory has no registered implementation, so it comes back failed — with a
message that names its platform and connection **and lists what is registered for `get_config`**:

```text
Host 'rtr-junos-1': no implementation of task 'get_config' is registered for platform 'junos' and
connection 'napalm', in either colour. Registered for task 'get_config': ('ios', 'napalm', sync),
('eos', 'napalm', sync), ('eos', 'napalm', async). Install an implementation package that provides
it, or register your own with @implements('get_config', platform='junos', connection='napalm').
```

The `ios` and `eos` hosts still complete — both have a **sync** implementation, which is what this entry
point requires. That is the default, `on_missing="skip"` — note that the host is *not* skipped: it runs,
fails, and appears in `failed_hosts` like any other failed host.

## 4. Run the same contract from an event loop

```python
import asyncio
from nornir.plugins.runners import AsyncRunner


async def main():
    nr = InitNornir(config_file="config.yaml").with_runner(AsyncRunner(num_workers=50))
    results = await nr.arun_task(get_config, GetConfigInput(source="running"), connection="napalm")
    return results

asyncio.run(main())
```

Same contract, same registry, same result shape. The only difference is the entry point — and the colour it
requires. Nothing in the calling code branches on colour.

One thing to know before putting a big payload through this path: output validation runs on your event
loop's thread. A deep output model over a full running config is CPU work that delays other coroutines
while it happens. Keep output models cheap, or keep large blobs as plain string fields.

### The failure that matters most

`ios` has only a *sync* implementation, so under `arun_task` it fails — but not with a vague dispatch miss:

```text
Host 'rtr-ios-1': task 'get_config' is registered for platform 'ios' and connection 'napalm' in
the sync colour only, but 'await nr.arun_task(...)' requires the async colour. Either run it
through the other entry point, 'nr.run_task(...)', or install an implementation of task
'get_config' that is async for (platform='ios', connection='napalm').
```

This is the common case while the plugin ecosystem migrates, which is why it is a distinct exception class
rather than a variant message — you can catch it, and Nornir's own tests assert the distinction by class.

## 5. Gate a change-bearing run

Before applying a change, refuse to start unless every target is covered:

```python
from nornir.core.exceptions import TaskCoverageError

try:
    nr.run_task(
        set_config,
        SetConfigInput(config=payload),
        connection="napalm",
        on_missing="fail_run",
    )
except TaskCoverageError as e:
    for host, gap in e.uncovered.items():
        print(f"{host}: {gap.kind} (platform={gap.platform}, connection={gap.connection})")
    raise
```

No device is contacted. Each entry says *why* the host is uncovered — `not_registered`, `wrong_colour` (with
`gap.available_colour` set), or `no_connection` — so partial coverage is a decision you make rather than a
surprise you discover halfway through a fleet.

`on_missing` is validated, not just defaulted. `on_missing="fail-run"` raises `ValueError` immediately
rather than quietly falling back to `"skip"` — a typo on a safety gate must not silently disable the gate.

## 5b. Migrating from hand-written dispatch

If you already have this:

```python
def get_config(task):
    if task.host.platform == "ios":
        return ios_get_config(task)
    elif task.host.platform == "eos":
        return eos_get_config(task)
    raise ValueError(f"unsupported platform {task.host.platform}")

nr.run(get_config)
```

each arm becomes an implementation. Decorate the existing functions with `@implements(...)` naming their
platform and connection, define a `TaskDefinition` for the shape they already return, register them, and
call `nr.run_task(...)`. The `raise ValueError` arm disappears — an uncovered host now produces a failed
`Result` naming what is registered, instead of taking down the host with a generic error.

## 6. Let each host bring its own transport

Drop the run-level `connection` and let the inventory decide:

```yaml
# hosts.yaml
rtr-ios-1:
  platform: ios
  preferred_connection: netmiko

rtr-eos-1:
  platform: eos
  groups: [datacenter]

# groups.yaml
datacenter:
  preferred_connection: napalm         # inherited by every member
```

```python
results = nr.run_task(get_config, GetConfigInput(source="running"))   # no connection= argument
```

`rtr-ios-1` runs the `(ios, netmiko)` implementation; `rtr-eos-1` inherits `napalm` from its group and runs
`(eos, napalm)`. Precedence is: run-level argument → host's `preferred_connection` → graceful per-host
failure. A run-level `connection=` still wins for every host when you pass it.

Inheritance uses the same machinery as `platform` and `hostname`, so group and defaults resolution needs no
new rules to learn.

---

## What this walkthrough proves

| Step | Requirements | Success criteria |
|------|-------------|-----------------|
| 1 | FR-001, FR-019 | SC-010 |
| 2 | FR-002, FR-003, FR-022 | SC-007 |
| 3 | FR-004, FR-007, FR-008, FR-010, FR-011, FR-014, FR-020, FR-025 | SC-001, SC-003, SC-004, SC-006 |
| 4 | FR-005, FR-006, FR-011, FR-015, FR-016, FR-017 | SC-002, SC-005, SC-008, SC-009 |
| 5 | FR-012, FR-018, FR-024 | SC-006 |
| 5b | FR-023 | SC-001 |
| 6 | FR-009, FR-013 | SC-001 |

Every snippet above is executable against the fake implementations in `tests/`; the notebook version runs
against them under `make nbval` so its output is verified rather than written by hand.
