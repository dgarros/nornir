---

description: "Task list for async support in the Nornir core"
---

# Tasks: Async Support in the Nornir Core

**Input**: Design documents from `/specs/001-async-core-support/`

**Prerequisites**: plan.md, spec.md, research.md, data-model.md, contracts/public-api.md, quickstart.md

**Tests**: **REQUIRED** for this feature. The spec carries explicit Testing Decisions from the source
PRD, and Constitution IV states "Every behavioural change MUST arrive with tests." Test tasks are not
optional here.

**Organization**: Tasks are grouped by user story. Story phases are ordered to match plan.md's
**delivery order 1 → 3 → 2 → 4**, which is deliberately not the PRD's phase numbering.

## Format: `[ID] [P?] [Story] Description`

- **[P]**: Can run in parallel (different files, no dependencies)
- **[Story]**: Which user story this task belongs to (US1–US5)
- Exact file paths are given in every task

## Path Conventions

Existing flat library layout (plan.md → Structure Decision): `nornir/` for the package, `tests/`
mirroring it, `docs/` for Sphinx + nbval notebooks. No `src/`, no new top-level directory.

## Test style — applies to every test task below

The suite uses **`pytest-asyncio` in `asyncio_mode = "strict"`** (spec.md → Clarifications; research.md
D9). Which style a test uses is **forced by what it exercises, not by preference**:

| Testing… | Style |
|----------|-------|
| `arun`, `astart`, `task.arun`, async connections — anything awaited directly | `@pytest.mark.asyncio async def test_…` |
| anything reached through `nr.run()` — the loop-owning entrypoint | plain sync `def test_…` |
| the FR-010 loop guard, and cross-loop connection reuse | plain sync `def test_…`, driving loops by hand with `asyncio.run()` |

`AsyncRunner.run()` calls `asyncio.run()`, which **raises** when a loop is already running. Because a
`pytest-asyncio`-managed test always has a running loop, marking the `nr.run()` tests async would turn
every one of them into a `RunnerInEventLoopError` — they would pass while asserting the wrong thing. Add a
short comment to that effect in each test module; it is a non-obvious trap for the next contributor.

## Delivery-phase map

Two numbering schemes are in play. Keep them straight:

| PRD phase | Ships | Task phases | User stories |
|-----------|-------|-------------|--------------|
| Phase 1 | **1st** — PR #1 | Phases 2, 3, 4, 5 | US1, US3, US4 |
| Phase 3 | **2nd** — PR #2 | Phase 6 | US2 |
| Phase 2 | **3rd** — PR #3 | Phase 7 | US5 |
| Phase 4 | deferred | — | — |

Each PR must leave `make tests` green on its own.

---

## Phase 1: Setup & Gates

**Purpose**: Satisfy the constitutional gate and establish a verified baseline before touching code.

- [X] T001 Confirm the tracking GitHub issue and record its number in the Dependencies section of `specs/001-async-core-support/spec.md`. **This is a pre-merge gate, not a pre-implementation one** — constitution v1.2.0 requires the issue to exist before the pull request merges, and explicitly does not block prototyping on a branch. Implementation may proceed without it; the PR may not merge without it. Candidate: **#881 "Async Architecture Topics"** (open, ktbyers) is a maintainer-opened umbrella design issue explicitly covering sync/async interaction, Runner, Tasks, Error Handling, Tests, and Document — its sub-issue #880 is scoped to async *inventory*, which this spec puts out of scope. Either confirm #881 as this spec's tracker or file a dedicated child issue. The issue must also carry the two maintainer sign-offs from the Complexity Tracking table of `specs/001-async-core-support/plan.md`: approval for two new in-tree plugins (Constitution II), and acceptance of the sibling-protocol deviation from the PRD's wording. Filing or confirming is a maintainer action, not a code change.
- [X] T002 Establish the baseline: run `uv sync --locked` then `make tests` at the repository root and record that all five gates (ruff, mypy, nbval, pytest, docs) pass before any edit. Capture the pytest pass count **and the warning output** — SC-001 is proven by that count not decreasing and no existing test file changing beyond the exceptions listed in `specs/001-async-core-support/quickstart.md` → Gates. The warning capture matters because T004 touches pytest configuration.
- [X] T003 [P] Add `pytest-asyncio` to the `dev` dependency group in `pyproject.toml`, **unpinned (`*`)** per the constitution's rule that development dependencies are unpinned except `ruff`. Run `uv lock` and confirm the resulting `uv.lock` diff contains **only** `pytest-asyncio` and its transitive dependencies — nothing opportunistic. This is the one and only permitted dependency change in the whole feature, and it belongs to PR #1. (spec.md → Clarifications; research.md D9)
- [X] T004 Create the `[tool.pytest.ini_options]` table in `pyproject.toml` with `asyncio_mode = "strict"`. **Read this before editing**: the existing `[tool.pytest]` table (around line 307) is **dead configuration** — pytest reads `[tool.pytest.ini_options]`, so its `filterwarnings` entry ignoring `ConflictingConfigurationWarning` has never applied. Do **not** blindly move that entry into the new live table: doing so would start suppressing a warning the suite currently surfaces, which is a silent behavioural change to test output smuggled in under a dependency addition. Decide deliberately and note the decision in the PR. **Outcome (2026-07-26): the premise above is false for pytest 9.0.3, which this repo resolves.** pytest 9 reads `[tool.pytest]` as native TOML (`configfile: pyproject.toml`) — the table is live, not dead — and hard-errors when `[tool.pytest.ini_options]` also exists ("Cannot use both … simultaneously"). `asyncio_mode = "strict"` was therefore added to the existing `[tool.pytest]` table, no `[tool.pytest.ini_options]` table was created, and `filterwarnings` was left exactly as-is. No change to test output.
- [X] T005 Re-run `make pytest` after T003 and T004 and confirm the result is **identical** to the T002 baseline — same pass count, same warnings. Adding the test driver must not change the outcome of a single existing test. If results shift, the `[tool.pytest.ini_options]` table is the first suspect.
- [X] T006 [P] Record the post-T003 `uv.lock` hash. From this point on, **any** further `uv.lock` change in this feature is a defect: FR-007 permits no new runtime dependency, and `pytest-asyncio` is the only development dependency sanctioned. PR #2 and PR #3 must show no `uv.lock` diff at all.

**Checkpoint**: Gate satisfied, baseline green, test driver installed with the existing suite unchanged, dependency tripwire set.

---

## Phase 2: Foundational (Blocking Prerequisites)

**Purpose**: The `Task.start` refactor and the exception hierarchy that every user story builds on.

**⚠️ CRITICAL**: No user story work can begin until this phase is complete. `Task.start` is the
hottest path in the codebase and the single riskiest edit in the feature.

- [X] T007 Add a `RecordingProcessor` test helper plus a hook-ordering assertion to `tests/core/test_processors.py`, asserting the exact sequence `task_started` → `task_instance_started` → `task_instance_completed` → `task_completed` for a sync task on `ThreadedRunner`. This must be written and passing **against the unrefactored code** so it pins current behaviour before T008 moves anything. (quickstart Scenario 10, critique E11)
- [X] T008 Refactor `Task.start` in `nornir/core/task.py` into four private helpers — `_start_before(host)`, `_start_result(r, host)`, `_start_exception(e, host)`, `_start_after(r, host)` — leaving `start` as a thin try/except over them. Pure refactor: **no behavioural change whatsoever**. All processor dispatch, `NornirSubTaskError` vs bare `Exception` handling, traceback logging, severity-level defaulting, and `results.insert(0, r)` semantics move into the helpers unchanged. (research.md D3)
- [X] T009 Commit T007+T008 **as their own commit**, separate from every async addition, and verify `make pytest` passes with zero existing test changes. This is the checkpoint that makes the refactor auditable; do not proceed until it is green. (plan.md → Phase sequencing)
- [X] T010 [P] Add the async exception hierarchy to `nornir/core/exceptions.py`: `NornirAsyncError(Exception)` as the base, plus `RunnerInEventLoopError`, `SyncTaskOnAsyncRunnerError`, `AsyncTaskOnSyncRunnerError`, `RunnerNotAsyncError`. Every message must name both the offending object and the corrective action — SC-008 requires a user can act without reading Nornir's source. Use the example wording in `specs/001-async-core-support/contracts/public-api.md` §8 as the standard.
- [X] T011 [P] Add `is_async_task(fn: Callable[..., Any]) -> bool` to `nornir/core/task.py`, returning `True` for coroutine functions **and** for callable objects whose `__call__` is a coroutine function. The `__call__` arm is required because `Task.__init__` accepts any `Callable`, not only functions. (research.md D4)
- [X] T012 [P] Add unit tests for `is_async_task` in `tests/core/test_tasks.py` covering: plain `def`, `async def`, `functools.partial` of each, a callable class with sync `__call__`, and a callable class with `async def __call__`.

**Checkpoint**: `Task.start` refactored and proven behaviour-identical; exceptions and colour detection available.

---

## Phase 3: User Story 1 - Write async tasks over an async transport (Priority: P1) 🎯 MVP

**Goal**: An `async def` task runs concurrently across the inventory through the unchanged `nr.run()`,
returning result objects identical in shape to the sync path.

**Independent Test**: Select `AsyncRunner`, run an `async def` task that awaits `asyncio.sleep` against
a multi-host inventory via `nr.run()`, and assert every host produced a result and the
`AggregatedResult` matches the shape of the threaded run of a sync twin.

**Note on scope**: Phase 1 satisfies US1 for users driving an async library directly inside their own
task (an `httpx` call needs no Nornir connection plugin). US5 adds the same capability through Nornir's
managed connection lifecycle.

### Tests for User Story 1

> Write these first and confirm they fail before implementing.

- [X] T013 [P] [US1] Unit tests for `Task.astart` in `tests/core/test_tasks.py`: an `async def` task produces a `MultiResult` indistinguishable from `start`'s for the sync twin — same type, same ordering (own result first), same `name`, same `severity_level` defaulting, same `failed` flag. A raising async task yields a failed `Result` carrying the exception, and does not propagate.
- [X] T014 [P] [US1] Unit tests for `Task.arun` (async subtasks) in `tests/core/test_tasks.py`: `await task.arun(sub)` appends to `MultiResult` exactly as `task.run(sub)` does; a failing subtask raises `NornirSubTaskError` and short-circuits the remaining grouped task. (quickstart Scenario 6)
- [X] T015 [P] [US1] End-to-end test in `tests/plugins/processors/test_async_runner.py`: an `async def` task over N hosts via `AsyncRunner` returns an `AggregatedResult` whose keys, per-host `MultiResult` lengths, and `failed` flags match the `ThreadedRunner` run of the sync twin. (quickstart Scenario 2, SC-002)
- [X] T016 [P] [US1] Failure-isolation test in `tests/plugins/processors/test_async_runner.py`: one host raising leaves every other host completing, the failure is recorded on that host only, and existing `raise_on_error` behaviour holds on both `True` and `False`.
- [X] T017 [P] [US1] Extend the hook-ordering assertion from T007 in `tests/core/test_processors.py` to cover the async path: the same `RecordingProcessor` sequence must hold for an `async def` task on `AsyncRunner`. (quickstart Scenario 10)

### Implementation for User Story 1

- [X] T018 [US1] Implement `Task.astart(host)` in `nornir/core/task.py` as the async mirror of `start`, reusing the T008 helpers verbatim so the only difference is `r = await self.task(self, **self.params)`. No copied error handling. (research.md D3)
- [X] T019 [US1] Implement `Task.arun(task, **kwargs)` in `nornir/core/task.py` as the async mirror of `run`: identical `parent_task` wiring, identical `severity_level` inheritance, `await run_task.astart(self.host)`, and the same `NornirSubTaskError` raise on subtask failure.
- [X] T020 [US1] Add the `AsyncRunnerPlugin` protocol to `nornir/core/plugins/runners.py` with `__init__`, `run(task, hosts)`, and async `arun(task, hosts)`. Leave `RunnerPlugin` **byte-for-byte unchanged** — `AsyncRunnerPlugin` is a structural superset, which is what lets `Nornir._runner: RunnerPlugin` stay untyped-changed (FR-011).
- [X] T021 [US1] Implement `AsyncRunner` in `nornir/plugins/runners/__init__.py` with `arun` as the real implementation: `asyncio.Semaphore(self.num_workers)` **constructed inside `arun`, never in `__init__`** (a semaphore built outside a loop binds to a dead one), each host wrapped as `async with sem: await task.copy().astart(host)`, all gathered with `asyncio.gather` **without** `return_exceptions` so cancellation still propagates to children, and results keyed by zipping `hosts` against the ordered gather output. (research.md D5)
- [X] T022 [US1] Implement `AsyncRunner.run(task, hosts)` in `nornir/plugins/runners/__init__.py` as `asyncio.run(self.arun(...))`, preceded by the running-loop guard: probe `asyncio.get_running_loop()` and raise `RunnerInEventLoopError` if one exists, with a message naming `arun()`. Never `nest_asyncio`, never patch or replace the caller's loop. (FR-010, research.md D2)
- [X] T023 [US1] Register the runner as `async` under `[project.entry-points."nornir.plugins.runners"]` in `pyproject.toml`, alongside `serial` and `threaded`. Note the open question in plan.md about this name being a Python keyword — if the maintainer picks `asyncio` or `async_runner` instead, this is the only task that changes.
- [X] T024 [US1] Update the expected plugin set in `tests/core/test_registered_plugins.py` to include the new runner. This is one of only two pre-existing test files this feature may touch.

**Checkpoint**: `async def` tasks run concurrently through the unchanged `nr.run()`. US1 is independently demonstrable.

---

## Phase 4: User Story 3 - Fan out across thousands of hosts with a concurrency cap (Priority: P2)

**Goal**: Coroutine-based concurrency with a configurable cap, low per-host overhead, no per-host OS
thread.

**Independent Test**: Configure `AsyncRunner(num_workers=3)` over far more hosts, assert peak observed
in-flight executions never exceeds 3 while all hosts complete, and assert thread count does not grow
with host count.

### Tests for User Story 3

- [X] T025 [P] [US3] Semaphore-bounding test in `tests/plugins/processors/test_async_runner.py`: an in-flight counter incremented and decremented inside the task (safe without a lock — single-threaded loop, no `await` between the increment and the peak read) proves `peak <= num_workers` with M hosts where M > num_workers, and that all M still produce results. (quickstart Scenario 3, SC-005)
- [X] T026 [P] [US3] Default-worker-count test in `tests/plugins/processors/test_async_runner.py`: `AsyncRunner().num_workers == 20`, matching `ThreadedRunner` (FR-008).
- [X] T027 [P] [US3] No-thread-growth test in `tests/plugins/processors/test_async_runner.py`: `threading.active_count()` after an async run over N hosts has not grown by N. (SC-006)
- [X] T028 [P] [US3] Config-selection test in `tests/core/test_InitNornir.py`-style coverage inside `tests/plugins/processors/test_async_runner.py`: `InitNornir` with `runner={"plugin": "async", "options": {"num_workers": 100}}` yields an `AsyncRunner` with `num_workers == 100`, proving FR-012 needs no configuration-code change.
- [X] T029 [P] [US3] Equal-concurrency parity test in `tests/plugins/processors/test_async_runner.py`: at matched worker counts, an async run over N hosts completes and does not grow OS threads with N. Assert **structural** properties, not wall-clock — the existing `test_blocking_task_multithreading` asserts `delta.seconds == 2` and that is exactly the flake pattern not to copy. (SC-009)

### Implementation for User Story 3

- [X] T030 [US3] Add the `num_workers: int = 20` constructor parameter and attribute to `AsyncRunner` in `nornir/plugins/runners/__init__.py`, with a docstring stating the cap protects devices rather than the client, and that users fanning out to thousands must raise it explicitly. (research.md D5)
- [X] T031 [US3] Log the effective `num_workers` at `debug` on `AsyncRunner.arun` entry in `nornir/plugins/runners/__init__.py`. This is the single most predictable support question the feature generates — a user whose 5000-host run is slow has no other signal that the cap is 20. (FR-017, critique E13)

**Checkpoint**: Concurrency is bounded, configurable, thread-free, and observable.

---

## Phase 5: User Story 4 - Adopt async gradually alongside sync (Priority: P2)

**Goal**: Async and sync tasks coexist — runners swap per call, result objects are shared, existing
sync code needs no edit, and colour mismatches fail loudly instead of silently.

**Independent Test**: In one script, run a sync task with `ThreadedRunner` and an async task with
`AsyncRunner` off the same inventory; assert both return interchangeable `AggregatedResult` objects and
that `with nornir_object:` works under either runner.

### Tests for User Story 4

- [X] T032 [P] [US4] Coexistence test in `tests/plugins/processors/test_async_runner.py`: from one Nornir object, `with_runner(ThreadedRunner())` on a sync task and `with_runner(AsyncRunner())` on an async task both succeed and yield result objects the same downstream code can process. (quickstart Scenario 2)
- [X] T033 [P] [US4] Sync-task-on-async-runner test in `tests/plugins/processors/test_async_runner.py`: `SyncTaskOnAsyncRunnerError` is raised, its message names the task and requires `async def`, and it is raised **before any host runs** — assert via a counter that no per-host work occurred. (quickstart Scenario 5b, FR-009)
- [X] T034 [P] [US4] Async-task-on-sync-runner test in `tests/core/test_tasks.py`: `AsyncTaskOnSyncRunnerError` is raised naming `AsyncRunner`, and **no `"coroutine ... was never awaited"` RuntimeWarning is emitted**. Use `warnings.catch_warnings(record=True)` — `pytest.warns(None)` is deprecated since pytest 7 and an error in pytest 8. (quickstart Scenario 5c, critique E10)
- [X] T035 [P] [US4] Loop-guard test in `tests/plugins/processors/test_async_runner.py`: calling `nr.run()` with `AsyncRunner` from inside a running loop raises `RunnerInEventLoopError` with `arun` in the message, and the caller's loop remains usable afterwards. (quickstart Scenario 5a)
- [X] T036 [P] [US4] Context-manager test in `tests/plugins/processors/test_async_runner.py`: `with InitNornir(...) as nr:` configured with the async runner does **not** raise on exit; `nr.close_connections()` called directly does not raise; and the sync-runner behaviour is unchanged. (quickstart Scenario 9, SC-010, FR-016)

### Implementation for User Story 4

- [X] T037 [US4] Add the up-front colour check to `AsyncRunner.arun` in `nornir/plugins/runners/__init__.py`: if `is_async_task(task.task)` is false, raise `SyncTaskOnAsyncRunnerError` before fanning out — one clear error rather than N identical per-host failures, and no wasted work. (research.md D4)
- [X] T038 [US4] Add the awaitable guard to `Task.start` in `nornir/core/task.py`: if the task's return value is awaitable, `close()` the coroutine to suppress the bare `RuntimeWarning` and raise `AsyncTaskOnSyncRunnerError`. **This is the feature's only behavioural change on the sync path** — it affects solely input that previously produced `Result(result=<coroutine object>)` plus a warning, so FR-002 holds in substance. Comment the reasoning at the guard. (research.md D4, plan.md Complexity Tracking)
- [X] T039 [US4] Make `Nornir.close_connections` colour-aware in `nornir/core/__init__.py`: build an `async def` inner task awaiting `task.host.aclose_connections()` when `self.runner` exposes `arun`, and the existing sync inner task otherwise. Signature and return type are unchanged, so `__exit__` and every existing caller are untouched. **Without this, `with nornir_object:` raises on exit for every async user**, because the framework's own housekeeping trips the T037 guard. (FR-016, research.md D12)
- [X] T040 [US4] Add a comment at the T039 dispatch site in `nornir/core/__init__.py` recording the general rule: FR-009's colour check constrains **user** tasks; Nornir's own internal tasks adapt to the configured runner. Any future internal task must follow this pattern or reintroduce the bug.

**Checkpoint**: Sync and async coexist, mismatches are loud, and the context-manager form works under both runners. **PR #1 (PRD Phase 1) is now complete — run `make tests` and ship it.**

---

## Phase 6: User Story 2 - Await Nornir from inside an event loop (Priority: P1)

**Goal**: `await nr.arun(task)` from inside a running loop, without blocking it.

**Independent Test**: From inside a running event loop, `await nr.arun(async_task)` while a heartbeat
coroutine ticks on the same loop; assert results return and the heartbeat advanced.

**Delivery note**: this is PRD Phase 3, shipped **second** — before the connection work. It depends only
on Phase 1, delivers the highest-priority story, and its single caller-owned loop is what makes the
cross-loop connection hazard in US5 structurally impossible on this path.

### Tests for User Story 2

- [X] T041 [P] [US2] `arun` equivalence test in `tests/core/test_async.py` (new file): `await nr.arun(task)` returns the same `AggregatedResult` shape as `nr.run()` for the same task and inventory, with identical `raise_on_error` behaviour on both settings.
- [X] T042 [P] [US2] Non-blocking test in `tests/core/test_async.py`: a heartbeat coroutine created on the same loop keeps being scheduled during `await nr.arun(...)`. Assert the tick count **advanced** (`ticks > 1`), never a wall-clock duration. (quickstart Scenario 4, SC-003)
- [X] T043 [P] [US2] Sync-runner rejection test in `tests/core/test_async.py`: `await nr.arun(...)` with `ThreadedRunner` configured raises `RunnerNotAsyncError` naming `AsyncRunner`, never a bare `AttributeError`. (quickstart Scenario 5d)
- [X] T044 [P] [US2] Cancellation test in `tests/core/test_async.py`: cancelling the task awaiting `arun` propagates to every in-flight host and no host coroutine completes afterwards. This pins the behaviour research.md D5 gets free from `gather`, so it cannot silently regress. (quickstart Scenario 11, spec edge case)
- [X] T045 [P] [US2] `aclose_connections` test in `tests/core/test_async.py`: awaiting it from inside a loop closes connections and leaves `host.connections` empty.

### Implementation for User Story 2

- [X] T046 [US2] Extract `_prepare_run(...) -> tuple[Task, list[Host]]` from `Nornir.run` in `nornir/core/__init__.py`: build the `Task`, dispatch `processors.task_started`, compute `run_on` from `on_good`/`on_failed`, and emit the existing log line. Pure extraction, no behavioural change. (research.md D6)
- [X] T047 [US2] Extract `_finalize_run(run_task, result, raise_on_error) -> AggregatedResult` from `Nornir.run` in `nornir/core/__init__.py`: resolve `raise_on_error` against config, either raise or update `data.failed_hosts`, then dispatch `processors.task_completed`. Rewrite `run` as four lines over the two helpers and confirm the existing suite still passes.
- [X] T048 [US2] Implement `Nornir.arun` in `nornir/core/__init__.py` with a signature byte-for-byte identical to `run`'s, calling the same two helpers and awaiting `self.runner.arun(...)`. Raise `RunnerNotAsyncError` when the configured runner has no `arun`, naming the configured runner and `AsyncRunner`.
- [X] T049 [US2] Implement `Nornir.aclose_connections(on_good=True, on_failed=False)` in `nornir/core/__init__.py` as the async mirror of `close_connections`, sharing the same async inner task added in T039. Deliberately **not** adding `__aenter__`/`__aexit__` — the PRD does not ask for it and `try/finally` covers it (research.md D6).

**Checkpoint**: Nornir is embeddable in an async application. **PR #2 (PRD Phase 3) is complete — run `make tests` and ship it.**

---

## Phase 7: User Story 5 - Build an async connection plugin from a reference (Priority: P2)

**Goal**: A documented async connection protocol, async `Host` accessors, and a working in-tree
reference an author can copy.

**Independent Test**: Following the shipped reference, implement a second toy async connection plugin in
a test, register it, and open/use/close it inside an async task — with zero core changes. If that
requires touching core, the reference is not a usable template.

### Tests for User Story 5

- [ ] T050 [P] [US5] Create `tests/plugins/connections/__init__.py` — the directory does not exist yet and needs it to match the `tests/plugins/inventory/` convention, otherwise collection fails confusingly rather than clearly. (critique E12)
- [ ] T051 [P] [US5] Loopback echo fixture in `tests/plugins/connections/test_echo.py`: start a TCP echo server with `asyncio.start_server` on 127.0.0.1 and tear it down per test. TCP loopback only — no subprocess or signal APIs, which is where Windows' Proactor loop actually differs. (Constitution IV)
- [ ] T052 [P] [US5] Integration test in `tests/plugins/connections/test_echo.py`: an async task calls `await task.host.aget_connection("async_echo", ...)`, sends a payload, receives the echo, and the connection is closed afterwards. (quickstart Scenario 7)
- [X] T053 [P] [US5] Sync-plugin-unbroken test in `tests/core/test_connections.py`: a connection plugin implementing only `open`/`close` still registers and still works through `get_connection`, and `aget_connection` against it raises `ConnectionNotAsync` naming the connection. This is the test that proves FR-004's "without breaking existing sync plugins".
- [X] T054 [P] [US5] Connection-cache semantics test in `tests/core/test_connections.py`: opening `"x"` async when `"x"` is already open raises `ConnectionAlreadyOpen`; `aclose_connection` on an unopened name raises `ConnectionNotOpen`; a cache mixing sync and async plugins closes correctly via `aclose_connections`.
- [X] T055 [P] [US5] Cross-loop guard test in `tests/core/test_connections.py`: a connection opened under one loop and reached from another raises `ConnectionLoopMismatchError` with `arun` in the message, rather than hanging or raising an opaque `RuntimeError`. (quickstart Scenario 8b, FR-015)
- [ ] T056 [P] [US5] Connection-cleanup test in `tests/plugins/connections/test_echo.py`: two sequential `nr.run()` calls each opening the connection both succeed, and `host.connections` is empty afterwards — proving `AsyncRunner.run` closes async connections before tearing down its loop. Plus the `arun` counterpart, where reuse across calls under one loop **is** supported. (quickstart Scenario 8a/8c, FR-015)
- [ ] T057 [P] [US5] Template-usability test in `tests/plugins/connections/test_echo.py`: define a *second* toy async connection plugin in the test module by following `echo.py`, register it, and use it — asserting no core change is needed. This is the test that actually verifies SC-004.

### Implementation for User Story 5

- [X] T058 [US5] Add the `AsyncConnectionPlugin` protocol to `nornir/core/plugins/connections.py` with async `aopen(...)` taking the **identical** parameter list as `ConnectionPlugin.open` (hostname, username, password, port, platform, extras, configuration), async `aclose()`, and the `connection` property. Leave `ConnectionPlugin` **byte-for-byte unchanged** — adding these to it would make them required for structural conformance and break every third-party sync plugin under mypy, violating FR-004's own second clause. Document that reasoning in the module. (research.md D7)
- [X] T059 [US5] Add `ConnectionNotAsync(ConnectionException)` and `ConnectionLoopMismatchError(ConnectionException)` to `nornir/core/exceptions.py`, alongside the existing `ConnectionAlreadyOpen`/`ConnectionNotOpen` family. `ConnectionLoopMismatchError`'s message must name `arun()` as the supported way to reuse connections across calls.
- [X] T060 [US5] Implement `Host.aopen_connection(...)` in `nornir/core/inventory.py`, mirroring `open_connection`'s signature exactly and **reusing `get_connection_parameters` and `_get_connection_options_recursively` verbatim** — all inventory precedence resolution (host → groups → defaults) is already colour-blind. The only difference is `await conn_obj.aopen(...)` in place of `conn_obj.open(...)`. Raise `ConnectionNotAsync` if the resolved plugin has no `aopen`.
- [X] T061 [US5] Record the opening event loop for each async connection in `nornir/core/inventory.py`, as a loop **id or weak reference — never a strong reference**, or closed loops are pinned in memory for the process lifetime. (FR-015, research.md D11)
- [X] T062 [US5] Implement `Host.aget_connection(connection, configuration)` in `nornir/core/inventory.py`: return the cached connection after verifying it belongs to the current loop (raising `ConnectionLoopMismatchError` if not), else open one with resolved parameters. Add a comment marking the known ceiling: the `not in self.connections` test and the insert are separated by an `await`, so concurrent `aget_connection` for the same host and name is unsupported; a per-host `asyncio.Lock` is the upgrade path but would put loop-bound state on `Host`, which is the D11 bug. (critique E4)
- [X] T063 [US5] Implement `Host.aclose_connection(connection)` and `Host.aclose_connections()` in `nornir/core/inventory.py`, awaiting `aclose()` on async plugins and calling `close()` on sync ones so a mixed cache closes correctly. Preserve `ConnectionNotOpen` semantics.
- [ ] T064 [US5] Implement the `AsyncEcho` reference plugin in `nornir/plugins/connections/echo.py` over `asyncio.open_connection` — stdlib only. **Not** asyncssh or httpx: both would be new runtime dependencies, which FR-007 and Constitution II forbid. (research.md D8)
- [ ] T065 [US5] Make `AsyncEcho`'s omissions explicit in `nornir/plugins/connections/echo.py`: a module docstring stating it is a protocol reference only, performs no authentication and no encryption, and must not be used against real devices; plus a comment at each ignored credential parameter marking where a real plugin would authenticate. SC-004 makes this the file authors copy, so the missing trust boundary must be loud rather than implicit. (critique E6, X3)
- [ ] T066 [US5] Make `AsyncRunner.run` close async connections opened during the run before its `asyncio.run` loop is torn down, in `nornir/plugins/runners/__init__.py`. `arun` must **not** do this — its caller owns the loop and cross-call reuse is the supported pattern there. (FR-015, research.md D11)
- [ ] T067 [US5] Add the first `[project.entry-points."nornir.plugins.connections"]` block to `pyproject.toml`, registering `async_echo`. The group is currently consumed but never populated in-tree, so the block itself is new.
- [ ] T068 [US5] Update `tests/core/test_registered_plugins.py` for the newly-registered connection plugin. Verify no test assumed core registers zero connection plugins.

**Checkpoint**: Plugin authors have a documented contract and a working template. **PR #3 (PRD Phase 2) is complete — run `make tests` and ship it.**

---

## Phase 8: Documentation & Cross-Cutting Concerns

**Purpose**: Constitution V makes documentation part of the change, not a follow-up. `make docs` and
`make nbval` are required gates. Tasks are grouped by the PR they belong to.

### With PR #1 (PRD Phase 1)

- [ ] T069 Write `docs/adr/0001-async-support.md` from `specs/001-async-core-support/research.md`. The source PRD cites this file as the design of record and **it does not exist** (`docs/adr/` holds only `.gitkeep`). It must argue the three rejected alternatives the PRD only names — a parallel `AsyncNornir` class, an async-first facade, and `unasync` codegen — because a future maintainer asking "why not generate the sync code from async?" needs the answer in the repo.
- [ ] T070 Wire `docs/adr/` into the Sphinx toctree in `docs/index.rst`. Without this, the new page is an orphan document and `make docs` — a required gate — reports it.
- [ ] T071 [P] Create `docs/howto/async.ipynb` plus fixtures `docs/howto/async/config.yaml` and `docs/howto/async/inventory/hosts.yaml`, following the `handling_connections.ipynb` pattern. Cells must use `asyncio.run(...)` rather than top-level `await`: autoawait inside nbval is fragile, and the notebook stays copy-pasteable into a plain script. **Lead with the high-`num_workers` example**, not the default — the scale benefit is invisible at 20 and that is the feature's headline claim. (research.md D10, critique X1)
- [ ] T072 [P] Document the async contract in `docs/howto/async.ipynb`: tasks must not block the loop; the escape hatch for wrapping a blocking call; that the runner is uniform per call so mixing async and sync happens across calls, not within one; and that processor hooks must be non-blocking. State the consequence honestly, not just the rule — **every existing third-party processor blocks the loop**, because printing results is what processors do. They keep working; one doing slow I/O throttles an async run. (FR-013, FR-014, critique E3)
- [ ] T073 [P] List the new howto in `docs/howto/index.rst`.
- [ ] T074 [P] Cross-reference async from `docs/tutorial/overview.rst` so it is discoverable from where users already are, not only from a new page nobody navigates to. (critique P5)
- [ ] T075 [P] Document the `async` runner plugin and its `num_workers` option in `docs/configuration/parameters.rst`, alongside `serial` and `threaded`.
- [ ] T076 [P] Add the PRD Phase 1 entry to `CHANGELOG.rst`, marking it a MINOR-eligible additive change and noting the one sync-path behaviour change from T038.

### With PR #2 (PRD Phase 3)

- [ ] T077 [P] Extend `docs/howto/async.ipynb` with the `await nr.arun(...)` embedding example and a FastAPI-handler snippet, and document that `arun` is the supported way to hold connections across calls.
- [ ] T078 [P] Add the PRD Phase 3 entry to `CHANGELOG.rst`.

### With PR #3 (PRD Phase 2)

- [ ] T079 Document the async connection-plugin authoring contract in `docs/plugins/index.rst`: the `AsyncConnectionPlugin` protocol, why it is a sibling rather than optional members on `ConnectionPlugin`, registration through the existing entry-point group, and the `AsyncEcho` reference. Show `Nornir.arun`, `Task.arun`, and `AsyncRunnerPlugin.arun` **side by side** — an author implementing the third is exactly the person who will confuse them, since `Task.arun` takes a task function while the runner's takes a `Task` object. (FR-013, critique E2)
- [ ] T080 [P] Document the async connection lifetime rule in `docs/howto/async.ipynb`: connections opened under the loop-owning `nr.run()` do not survive it, and reuse across calls requires `arun`. (FR-015)
- [ ] T081 [P] Add the PRD Phase 2 entry to `CHANGELOG.rst`.

### Final verification (each PR)

- [ ] T082 Run `make tests` at the repository root — all five gates (ruff, mypy, nbval, pytest, docs) must pass. Confirm zero new `# type: ignore` or `# noqa`, and no additions to the suppression lists in `pyproject.toml` (Constitution III).
- [ ] T083 Confirm `uv.lock` is unchanged against the T006 hash. In PR #1 the only sanctioned diff is `pytest-asyncio` plus its transitive dependencies (T003); in PR #2 and PR #3 there must be **no** `uv.lock` diff at all. Anything else is a defect — FR-007 permits no new runtime dependency.
- [ ] T084 Run `make docker-tests` to reproduce the CI Linux environment, and confirm the GitHub Actions matrix covers Python 3.10–3.14 on Linux, macOS, and Windows for the new tests (Constitution IV).
- [ ] T085 Walk every scenario in `specs/001-async-core-support/quickstart.md` for the phases shipped in this PR, per the per-phase acceptance table at the end of that file.
- [ ] T086 Verify no pre-existing file was modified other than: `tests/core/test_registered_plugins.py`, `tests/core/test_processors.py`, `pyproject.toml` (dependency + pytest config + entry points), `uv.lock` (PR #1 only), `CHANGELOG.rst`, and the `docs/` pages named in Phase 8. Any other edit to an existing test means backward compatibility broke and SC-001 is not met.

---

## Dependencies & Execution Order

### Phase Dependencies

- **Phase 1 (Setup & Gates)**: no dependencies. **T001 no longer blocks implementation** — under constitution v1.2.0 the tracking issue is a pre-*merge* gate, so it must be resolved before the PR merges but not before code is written. Within the phase, T002 (baseline) must precede T003 → T004 → T005 (add the driver, configure it, prove the existing suite is unchanged), and T006 records the lock hash after T003.
- **Phase 2 (Foundational)**: depends on Phase 1. **Blocks all user stories.** T007 → T008 → T009 is a strict sequence; T010/T011/T012 are parallel with each other but must land before Phase 3.
- **Phase 3 (US1)**: depends on Phase 2. The MVP.
- **Phase 4 (US3)**: depends on Phase 3 — the cap is meaningless before async execution works.
- **Phase 5 (US4)**: depends on Phase 3 (needs `AsyncRunner` and `is_async_task`). Completes PR #1.
- **Phase 6 (US2)**: depends on Phase 3 only. **Ships as PR #2**, before Phase 7.
- **Phase 7 (US5)**: depends on Phase 3 (needs `astart`) and on T039 from Phase 5 (the async inner task). **Ships as PR #3.**
- **Phase 8 (Docs)**: per-PR subsections, each depending on that PR's implementation.

### User Story Dependencies

- **US1 (P1)**: depends only on Foundational. Independently testable and shippable.
- **US3 (P2)**: builds on US1's runner; independently testable via the bounding assertions.
- **US4 (P2)**: builds on US1; independently testable via coexistence and mismatch assertions.
- **US2 (P1)**: depends on US1's `AsyncRunner.arun`. Independently testable from inside a loop.
- **US5 (P2)**: depends on US1's `astart` and US4's T039. Independently testable via the loopback echo server.

No user story depends on US5, which is why the connection work can ship last without blocking anything.

### Parallel Opportunities

- T010, T011, T012 in Phase 2 — different concerns, after T009.
- All of T013–T017 (US1 tests) — different test targets.
- All of T025–T029 (US3 tests) — same file, so coordinate the writes, but logically independent.
- All of T032–T036 (US4 tests).
- All of T041–T045 (US2 tests) — one new file, `tests/core/test_async.py`.
- T050–T057 (US5 tests) — across two test files.
- Most of Phase 8: documentation files are independent of each other.

Note that tasks marked [P] which target the **same file** are logically parallel but need write
coordination. Within `tests/plugins/processors/test_async_runner.py` especially, several [P] tasks share
a file.

---

## Parallel Example: User Story 1

```bash
# Write all US1 tests together (they target different behaviours), confirm they fail:
Task: "T013 Unit tests for Task.astart in tests/core/test_tasks.py"
Task: "T014 Unit tests for Task.arun in tests/core/test_tasks.py"
Task: "T015 End-to-end test in tests/plugins/processors/test_async_runner.py"
Task: "T016 Failure-isolation test in tests/plugins/processors/test_async_runner.py"
Task: "T017 Async hook-ordering assertion in tests/core/test_processors.py"

# Then implement — T018/T019 (task.py) and T020 (runners protocol) are independent:
Task: "T018 Implement Task.astart in nornir/core/task.py"
Task: "T020 Add AsyncRunnerPlugin protocol to nornir/core/plugins/runners.py"
```

---

## Implementation Strategy

### MVP (US1 only)

1. Phase 1 — satisfy the issue gate, record the baseline.
2. Phase 2 — the `Task.start` refactor, on its own commit (T009). Do not skip this checkpoint.
3. Phase 3 — US1.
4. **STOP and VALIDATE**: quickstart Scenarios 1, 2, 6 pass; the existing suite is untouched.

At this point `async def` tasks run concurrently through the unchanged `nr.run()`. That is a genuinely
useful product on its own.

### Incremental Delivery

1. **PR #1 (PRD Phase 1)** — Phases 1–5 + Phase 8's PR #1 docs. Delivers US1, US3, US4.
2. **PR #2 (PRD Phase 3)** — Phase 6 + its docs. Delivers US2, the highest-priority story, and
   establishes the safe entrypoint for connection reuse.
3. **PR #3 (PRD Phase 2)** — Phase 7 + its docs. Delivers US5.
4. PRD Phase 4 (async processor hooks) — deferred, not planned.

Each PR leaves `make tests` green and is independently revertible. Rollback for a user is setting
`runner.plugin` back to `threaded`.

### Why PR #2 before PR #3

Both product and engineering point the same way. US2 is a P1 story and the loudest request behind the
feature, so sequencing it last would mean the top story is the one that does not ship if delivery stops
early. And `arun` runs under a single caller-owned loop, which makes the cross-loop connection hazard
structurally impossible on that path — so the connection lifecycle in PR #3 lands when there is already
a safe entrypoint to hold connections on, and T066's cleanup becomes a safety net rather than the only
defence. Phase 6 is cheap (T046–T049 are small), so the resequencing costs little.

---

## Notes

- [P] = logically parallel; check whether the target file is shared before running concurrently.
- Tests must be written and failing before their implementation tasks (Constitution IV).
- Commit after each task or logical group. T009 is a **mandatory** standalone commit boundary.
- `uv.lock` changes exactly once, in PR #1, adding only `pytest-asyncio` and its transitive deps (T003).
  Any other `uv.lock` diff, in any PR of this feature, is a defect (T006, T083).
- Test style is forced by what a test exercises — see "Test style" above before writing any test task.
- Three questions in plan.md's "Open questions for the maintainer" are unresolved and belong on the
  T001 issue: whether `AsyncRunner` should be in-tree at all, whether `async` is the right entry-point
  name given it is a Python keyword (public API from first release, unchangeable without a MAJOR), and
  whether accepting the PRD constitutes the Principle II approval for two new in-tree plugins. T023 is
  the only task the naming answer changes.
