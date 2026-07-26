# Quickstart / Validation Guide: Async Support in the Nornir Core

**Feature**: `specs/001-async-core-support` | **Date**: 2026-07-25

How to prove this feature works end to end. Each scenario maps to a success criterion and is
runnable. Full signatures live in [contracts/public-api.md](contracts/public-api.md); object-level
invariants in [data-model.md](data-model.md).

## Prerequisites

```bash
uv sync --locked
```

**No new runtime dependency** — `ruamel.yaml` stays Nornir's only one (FR-007, research.md D1). **One
new development dependency**: `pytest-asyncio`, unpinned in the `dev` group, with
`asyncio_mode = "strict"` in a new `[tool.pytest.ini_options]` table (research.md D9). `uv.lock`
therefore changes in **PR #1 only**; a `uv.lock` diff in PR #2 or PR #3, or one in PR #1 containing
anything beyond `pytest-asyncio` and its transitive dependencies, is a defect.

**Which test style to use** — this is forced, not stylistic:

| Testing… | Style |
|----------|-------|
| `arun`, `astart`, `task.arun`, async connections — anything awaited directly | `@pytest.mark.asyncio async def test_…` |
| anything reached through `nr.run()` | plain sync `def test_…` |

`AsyncRunner.run()` calls `asyncio.run()`, which **raises** when a loop is already running. A
`pytest-asyncio`-managed test always has a running loop, so marking the `nr.run()` tests async would turn
every one of them into a `RunnerInEventLoopError` — they would pass while asserting the wrong thing.

## Gates

```bash
make tests          # ruff + mypy + nbval + pytest + docs — all five must pass
make docker-tests   # reproduces the CI Linux environment
```

`make tests` passing with **no edits to existing tests** is the mechanical proof of SC-001 and FR-002.
Treat any change to a pre-existing test file (other than those noted below) as a signal that
backward compatibility broke.

Pre-existing files that legitimately need updating:

- `tests/core/test_registered_plugins.py` — asserts on the registered plugin set, which now includes
  `async` and `async_echo`.
- `tests/core/test_processors.py` — gains the hook-ordering assertion that pins the `Task._start_*`
  refactor.
- `pyproject.toml` — the `pytest-asyncio` dev dependency and `asyncio_mode` in the existing
  `[tool.pytest]` table.
- Any test asserting the exact set of `nornir.core.exceptions` members, if one exists.

Adding `pytest-asyncio` must not change the outcome of a single existing test. If the existing suite's
results shift, suspect the pytest configuration table — see the corrected note in the Prerequisites.

**Verified baseline (T002/T005, 2026-07-26, Linux, CPython 3.12, pytest 9.0.3)**: `make tests` green on
all five gates — ruff "All checks passed!", mypy "Success: no issues found in 44 source files", nbval
`117 passed`, pytest `118 passed, 6 warnings`, docs "build succeeded, 41 warnings". After adding
`pytest-asyncio` and `asyncio_mode`, `make pytest` is byte-identical on counts and warnings:
`118 passed, 6 warnings`.

**Dependency tripwire (T006)**: `uv.lock` sha256 after the `pytest-asyncio` addition is
`13c82cc922d1a70d089540b968bd9eac5db47bf896f59dbb57d9826773ba7111`. PR #2 and PR #3 must show no
`uv.lock` diff at all; any further change to this file in this feature is a defect (FR-007).

---

## Scenario 1 — Sync users are unaffected (SC-001, FR-002)

```bash
make pytest    # entire pre-existing suite, unmodified
```

**Expected**: all pass. No sync test file needs an edit; `nr.run()` keeps its signature and behaviour.

---

## Scenario 2 — An `async def` task runs concurrently (SC-002, FR-001, US1)

```python
import asyncio
from nornir import InitNornir
from nornir.plugins.runners import AsyncRunner

async def gather_facts(task):
    await asyncio.sleep(0.1)          # stands in for an async transport call
    return f"{task.host.name} ok"

nr = InitNornir(config_file="config.yaml")
result = nr.with_runner(AsyncRunner(num_workers=10)).run(gather_facts)

assert set(result.keys()) == set(nr.inventory.hosts)
assert not result.failed
print(result["host1"][0].result)      # -> "host1 ok"
```

**Expected**: an `AggregatedResult` identical in shape to the same run under `ThreadedRunner`. Note
`nr.run()` — not `arun()`: Phase 1 needs no new entrypoint.

**Cross-path equivalence check** — the real SC-002 assertion:

```python
def sync_twin(task):
    return f"{task.host.name} ok"

a = nr.with_runner(AsyncRunner()).run(gather_facts)
s = nr.with_runner(ThreadedRunner()).run(sync_twin)
assert a.keys() == s.keys()
assert [len(v) for v in a.values()] == [len(v) for v in s.values()]
assert a.failed == s.failed
```

---

## Scenario 3 — Concurrency is bounded (SC-005, FR-008, US3)

```python
in_flight = peak = 0

async def counted(task):
    global in_flight, peak
    in_flight += 1
    peak = max(peak, in_flight)
    await asyncio.sleep(0.05)
    in_flight -= 1

nr.with_runner(AsyncRunner(num_workers=3)).run(counted)
assert peak <= 3
```

**Expected**: `peak <= 3` with far more hosts than workers, and every host still produces a result.
Safe without a lock — single-threaded event loop, and the increments contain no `await`.

**Default check (FR-008)**: `assert AsyncRunner().num_workers == 20`.

**No threads (SC-006)**:

```python
import threading
before = threading.active_count()
nr.with_runner(AsyncRunner()).run(counted)
assert threading.active_count() <= before      # not before + len(hosts)
```

---

## Scenario 4 — Await from inside an event loop (SC-003, FR-003, US2)

```python
@pytest.mark.asyncio
async def test_arun_does_not_block_the_loop(nornir):
    ticks = 0
    async def heartbeat():
        nonlocal ticks
        while True:
            await asyncio.sleep(0.01)
            ticks += 1

    hb = asyncio.create_task(heartbeat())
    result = await nornir.with_runner(AsyncRunner()).arun(gather_facts)
    hb.cancel()

    assert not result.failed
    assert ticks > 1, "event loop was blocked"
```

**Expected**: results come back and `ticks > 1`. Assert that the heartbeat *advanced*, never a
wall-clock duration — timing assertions flake on loaded CI.

FastAPI equivalent (the actual user story, not a test):

```python
@app.post("/collect")
async def collect():
    result = await nr.arun(gather_facts)
    return {"failed": list(result.failed_hosts)}
```

---

## Scenario 5 — The error paths are actionable (SC-008, FR-009, FR-010)

Each of these must raise a Nornir exception whose message names the fix:

```python
# 5a. Loop-owning run() from inside a loop -> message names arun().
# This one IS an async test: it needs a live loop for run() to object to.
@pytest.mark.asyncio
async def test_run_inside_loop_raises(nornir):
    with pytest.raises(RunnerInEventLoopError, match="arun"):
        nornir.with_runner(AsyncRunner()).run(gather_facts)
    # and the loop is still usable afterwards — no patching
    await asyncio.sleep(0)

# 5b. Sync task on the async runner -> raised before any host runs
with pytest.raises(SyncTaskOnAsyncRunnerError, match="async def"):
    nr.with_runner(AsyncRunner()).run(sync_twin)

# 5c. Async task on a sync runner -> no "never awaited" warning
# NB: pytest.warns(None) is deprecated since pytest 7 and an error in pytest 8.
import warnings
with warnings.catch_warnings(record=True) as caught:
    warnings.simplefilter("always")
    with pytest.raises(AsyncTaskOnSyncRunnerError, match="AsyncRunner"):
        nr.with_runner(ThreadedRunner()).run(gather_facts)
assert not any("never awaited" in str(x.message) for x in caught)

# 5d. arun() with a sync-only runner
@pytest.mark.asyncio
async def test_arun_with_sync_runner(nornir):
    with pytest.raises(RunnerNotAsyncError, match="AsyncRunner"):
        await nornir.with_runner(ThreadedRunner()).arun(gather_facts)
```

Note the split: 5b and 5c go through `nr.run()` and so are **plain sync tests**; 5a and 5d need a live
loop and so are `@pytest.mark.asyncio`. 5a must also leave the caller's loop usable afterwards — no
patching (PRD edge case).

---

## Scenario 6 — Async subtasks (FR-005, US1)

```python
async def grouped(task):
    await task.arun(gather_facts)
    await task.arun(gather_facts, name="again")

result = nr.with_runner(AsyncRunner()).run(grouped)
assert len(result["host1"]) == 3        # own result + 2 subtasks, same as the sync path
```

Failure short-circuiting must match `Task.run`: a failing subtask raises `NornirSubTaskError` and the
rest of the grouped task does not execute.

---

## Scenario 7 — The reference async connection plugin (SC-004, FR-006, US5)

```python
async def echo_task(task):
    conn = await task.host.aget_connection("async_echo", task.nornir.config)
    return await conn.send("hello")

nr = InitNornir(config_file="config.yaml")
result = nr.with_runner(AsyncRunner()).run(echo_task)
assert result["host1"][0].result == "hello"
# no manual cleanup needed: run() closes async connections before its loop exits (FR-015)
```

Tests start a loopback echo server with `asyncio.start_server` — no real devices, works on Linux,
macOS, and Windows.

**Sync plugins keep working (FR-004)**: a plugin implementing only `open`/`close` still registers and
still works via `get_connection`. `aget_connection` against it raises `ConnectionNotAsync`.

**The SC-004 test that actually matters**: write a *second* toy async plugin by following
`echo.py`, register it in the test, and use it — with zero core changes. If that requires touching
core, the reference is not a usable template.

---

## Scenario 8 — Async connections do not outlive their loop (FR-015, research.md D11)

The defect this guards against: `nr.run()` creates and closes a loop per call, but `host.connections`
persists across calls, so a cached async connection would hold objects bound to a dead loop.

```python
# 8a. Two sequential run() calls, each opening the connection -> both succeed.
# run() must close async connections before its loop is torn down.
nr = InitNornir(config_file="config.yaml")     # runner.plugin: async
assert not nr.with_runner(AsyncRunner()).run(echo_task).failed
assert not nr.with_runner(AsyncRunner()).run(echo_task).failed    # would fail cross-loop
assert nr.inventory.hosts["host1"].connections == {}             # closed, not leaked

# 8b. A connection opened by hand outside the runner, then reached from a different
# loop, raises an actionable error rather than hanging or an opaque RuntimeError.
# Stays a SYNC test: it needs two distinct loops, which one async test cannot provide.
def test_cross_loop_reuse_raises(nornir):
    host = nornir.inventory.hosts["host1"]
    asyncio.run(host.aopen_connection("async_echo", nornir.config))
    with pytest.raises(ConnectionLoopMismatchError, match="arun"):
        asyncio.run(host.aget_connection("async_echo", nornir.config))

# 8c. Under arun(), one caller-owned loop -> reuse across calls is supported.
@pytest.mark.asyncio
async def test_connection_reuse_under_arun(nornir):
    assert not (await nornir.arun(echo_task)).failed
    assert not (await nornir.arun(echo_task)).failed    # same loop, cache reused
    await nornir.aclose_connections()
```

**Expected**: 8a and 8c pass; 8b raises with a message naming `arun()`. Also assert no strong reference
to a closed loop is retained — the loop record must be an id or weak reference, or the process
accumulates dead loops.

---

## Scenario 9 — The context-manager form works under the async runner (SC-010, FR-016)

The defect this guards against: `Nornir.__exit__` → `close_connections()` builds a **sync** inner task
and submits it through the runner, which the FR-009 colour check would reject under `AsyncRunner`.

```python
# 9a. The idiomatic form must not raise on exit.
with InitNornir(config_file="config.yaml") as nr:      # runner.plugin: async
    nr.run(echo_task)
# no exception on __exit__

# 9b. Direct call, same requirement.
nr = InitNornir(config_file="config.yaml")
nr.run(echo_task)
nr.close_connections()                                  # must not raise
assert nr.inventory.hosts["host1"].connections == {}

# 9c. Unchanged under a sync runner.
with InitNornir(config_file="threaded_config.yaml") as nr:
    nr.run(sync_twin)
```

**Expected**: all three pass. This is a Phase 1 gate, not Phase 2 — the moment `AsyncRunner` exists,
`with nornir_object:` must keep working.

---

## Scenario 10 — Processor hook ordering survives the refactor (E11)

The `Task._start_*` extraction moves processor dispatch into helpers. Ordering between
`task_instance_started`, the task call, and `task_instance_completed` is the invariant the existing suite
is least likely to catch.

```python
class RecordingProcessor:
    def __init__(self): self.calls = []
    # ... every hook appends its name to self.calls

EXPECTED = ["task_started", "task_instance_started", "task_instance_completed", "task_completed"]

p = RecordingProcessor()
nr.with_processors([p]).with_runner(ThreadedRunner()).run(sync_twin)
assert p.calls == EXPECTED

p2 = RecordingProcessor()
nr.with_processors([p2]).with_runner(AsyncRunner()).run(gather_facts)
assert p2.calls == EXPECTED      # identical sequence on the async path
```

Land this assertion **with the refactor commit**, before any async behaviour is layered on.

---

## Scenario 11 — Cancellation orphans nothing (spec edge case, P9)

```python
@pytest.mark.asyncio
async def test_cancellation_orphans_nothing(nornir):
    started = finished = 0
    async def slow(task):
        nonlocal started, finished
        started += 1
        await asyncio.sleep(5)
        finished += 1

    run = asyncio.create_task(nornir.with_runner(AsyncRunner(num_workers=5)).arun(slow))
    await asyncio.sleep(0.1)
    run.cancel()
    with pytest.raises(asyncio.CancelledError):
        await run

    assert started > 0                       # work had begun
    await asyncio.sleep(0.2)
    assert finished == 0                     # nothing survived cancellation
```

**Expected**: cancellation propagates to every in-flight host and no coroutine completes afterwards.
research.md D5 argues `asyncio.gather` gives this for free — this scenario is what stops that becoming
untrue when someone changes the gather.

---

## Scenario 12 — Docs are executable (Constitution V)

```bash
make nbval    # executes docs/tutorial/ and docs/howto/
make docs     # regenerates docs/api/** and builds Sphinx HTML
```

**Expected**: `docs/howto/async.ipynb` executes with genuine output. Cells use `asyncio.run(...)`
rather than top-level `await`, so the notebook works under nbval and stays copy-pasteable into a
plain script (research.md D10).

---

## Per-phase acceptance

Each phase must leave `make tests` green on its own — the phases ship as separate pull requests.
**Delivery order is 1 → 3 → 2 → 4** (plan.md, Phase sequencing); the table is in delivery order.

| Order | Phase | Scenarios that must pass | Delivers |
|-------|-------|--------------------------|----------|
| 1st | 1 | 1, 2, 3, 5a–5c, 6, 9, 10, 12 | `AsyncRunner`, coroutine-aware `Task`, colour-aware `close_connections` |
| 2nd | 3 | + 4, 5d, 11 | `Nornir.arun`, `Nornir.aclose_connections` |
| 3rd | 2 | + 7, 8 | async connection protocol, `Host.a*`, `AsyncEcho` |
| — | 4 | — | deferred (async processor hooks) |

Phase 1 is independently useful and independently shippable: Scenario 2 works with no new entrypoint.
Scenario 4 is gated on Phase 3, and Scenarios 7–8 on Phase 2.

Note that Scenarios 9 and 10 are **Phase 1** gates. Scenario 9 (`with nornir_object:` under the async
runner) is not deferrable to Phase 2 — the breakage appears the moment `AsyncRunner` exists, whether or
not any async connection plugin does. Scenario 8's connection-lifetime assertions arrive with Phase 2,
but the `AsyncRunner.run()` close-before-loop-teardown behaviour they test is built in Phase 1.
