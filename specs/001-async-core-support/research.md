# Phase 0 Research: Async Support in the Nornir Core

**Feature**: `specs/001-async-core-support` | **Date**: 2026-07-25

## Note on the missing ADR

The source PRD cites `docs/adr/0001-async-support.md` as the full design of record, including the
rejected alternatives. **That file does not exist in this repository** — `docs/adr/` contains only
`.gitkeep`, and there is no `docs/adr` entry in the Sphinx tree. The PRD was written against a design
document that was never committed (or lives outside the repo).

This research document therefore **reconstructs** the design decisions rather than deferring to the
ADR. Where the PRD states an outcome (phased/additive, runner-owned concurrency, no parallel
`AsyncNornir` class), that outcome is taken as given and the reasoning is rebuilt here. Where the PRD
is silent on mechanism, the decision is made below and marked as newly decided.

**Follow-up**: writing `docs/adr/0001-async-support.md` from this document is a task in Phase 1 of
delivery, so the citation in the PRD stops dangling.

---

## Codebase findings (what the seam actually looks like)

Verified by reading the source, not assumed:

| Fact | Location |
|------|----------|
| `RunnerPlugin` is a `Protocol` with exactly `__init__` and `run(task, hosts) -> AggregatedResult` | `nornir/core/plugins/runners.py:10` |
| `ThreadedRunner.run` submits `task.copy().start` per host to a `ThreadPoolExecutor` | `nornir/plugins/runners/__init__.py:34` |
| `Nornir.run` builds the `Task`, computes `run_on`, calls `self.runner.run(...)`, then handles `raise_on_error` and `task_completed` | `nornir/core/__init__.py:84-154` |
| `Task.start(host)` calls `self.task(self, **self.params)` and wraps non-`Result` returns in `Result(host=host, result=r)` | `nornir/core/task.py:98-100` |
| `Task.run(task, **kwargs)` builds a child `Task` with `parent_task=self` and calls `.start(self.host)` | `nornir/core/task.py:160-168` |
| `ConnectionPlugin` is a `Protocol` with `open`, `close`, `connection` | `nornir/core/plugins/connections.py:9` |
| `Host.get_connection` opens on demand and caches in `self.connections[name]` | `nornir/core/inventory.py:457` |
| Runner is selected by name from config: `RunnerConfig.plugin` default `"threaded"`, `options` dict passed to the plugin constructor | `nornir/core/configuration.py:199`, `nornir/init_nornir.py:32` |
| Supported Python is `>=3.10` (3.10–3.14 classifiers) | `pyproject.toml:9` |
| ruff has the `ASYNC` (flake8-async) rule set enabled | `pyproject.toml:138` |
| `make tests` = `ruff mypy nbval pytest docs`; notebooks under `docs/tutorial/` and `docs/howto/` are executed by nbval | `Makefile` |

The critical confirmation: **`Nornir.run` contains no concurrency logic at all** — it delegates
entirely to `self.runner.run(...)`. The PRD's central premise holds, and Phase 1 needs no change to
`Nornir` whatsoever.

---

## D1: Concurrency library — stdlib `asyncio`

**Decision**: stdlib `asyncio`. No new runtime dependency.

**Rationale**: Constitution Principle II — "The core MUST NOT take a new runtime dependency to serve
a single plugin's use case." Nornir's only runtime dependency today is `ruamel.yaml`. Everything
Phases 1–3 need (`Semaphore`, `gather`, `run`, `get_running_loop`) is stdlib. Resolves PRD open
question 1 and closes the "new dependency" governance gate as **not crossed**.

**Alternatives rejected**:

- **anyio** — gives structured concurrency and trio compatibility, but is a new runtime dependency on
  the core for a benefit (trio support) that no user story asks for. Its `TaskGroup` would be nice on
  3.10 (where stdlib `TaskGroup` does not exist), but `gather` is sufficient — see D5.
- **`asyncio.TaskGroup`** — the structured-concurrency answer from the stdlib, but 3.11+. The support
  matrix includes 3.10, so it is unavailable until 3.10 is dropped. Noted as a future simplification.

**Consequence**: trio users are not served. If wanted later, an anyio-based runner belongs in an
external plugin package — which is exactly what the runner seam is for.

---

## D2: How an async task runs through the unchanged `nr.run()`

**Decision**: `AsyncRunner` exposes **two** entrypoints:

- `run(task, hosts) -> AggregatedResult` — synchronous, satisfies the existing `RunnerPlugin`
  protocol. Internally `asyncio.run(self.arun(task, hosts))`. **It owns the loop.**
- `arun(task, hosts) -> AggregatedResult` — the real async implementation, awaited directly by
  `Nornir.arun` in Phase 3.

This is the PRD's "Option B". `nr.run()` keeps its exact signature and behaviour (FR-002); selecting
the async runner is the only change a user makes (FR-012).

**Rationale**: it makes Phase 1 genuinely zero-change to `Nornir` — the async path is entirely
inside a runner plugin — and it makes Phase 3 a thin addition rather than a rework, because
`Nornir.arun` just awaits the `arun` that already exists.

**Alternatives rejected**:

- **`AsyncRunner.run` raises, async only reachable via `arun`** — would make Phase 1 useless on its
  own (nothing could call it until Phase 3), collapsing the phasing the PRD is built on.
- **Run the loop on a background thread so `run()` works even inside a loop** — hides a thread in the
  "no threads" feature, gives two answers to "which loop am I on", and makes the error in FR-010
  disappear in favour of surprising cross-loop behaviour. Rejected as cleverness.

### The running-loop guard (FR-010)

`asyncio.run()` raises `RuntimeError("asyncio.run() cannot be called from a running event loop")`
when a loop is already running. That message does not mention Nornir or `arun()`. So `run()` checks
first:

```
try: asyncio.get_running_loop()
except RuntimeError: pass          # no loop — normal case, proceed
else: raise NornirAsyncRunnerInLoopError(...)   # message names arun()
```

Never `nest_asyncio`, never a patched loop, per the PRD edge case.

---

## D3: Coroutine-aware `Task` without duplicating its semantics

**Decision**: add `Task.astart(host)` and `Task.arun(task, **kwargs)` as async mirrors of `start` and
`run`, and **factor the shared non-awaiting logic into private helpers** so the semantics exist once.

`Task.start` is ~60 lines, of which exactly one differs in the async version (`r = self.task(...)`
becomes `r = await self.task(...)`). The other ~59 lines — processor started/completed dispatch,
`NornirSubTaskError` vs bare `Exception` handling, traceback logging, severity-level defaulting,
`self.results.insert(0, r)` — are identical.

Extract:

- `_start_before(host)` — set `self.host`, dispatch `(sub)task_instance_started`
- `_start_result(r, host)` — normalize a non-`Result` return into `Result`
- `_start_exception(e, host)` — the two `except` bodies, producing the failed `Result`
- `_start_after(r, host)` — name, severity defaulting, `results.insert`, `(sub)task_instance_completed`

`start` and `astart` then each become ~12 lines of try/except over those helpers.

**Rationale**: two independent copies of task-failure semantics is exactly the kind of duplication
that drifts — a fix to one path silently skips the other. This is a pure refactor of existing
behaviour with the existing test suite as the safety net (SC-001).

**Alternative rejected**: copy `start` into `astart`. Shorter diff today, guaranteed divergence
later; error handling is explicitly on the constitution's "never simplify away" list.

`Task.arun` mirrors `Task.run` identically: same `parent_task` wiring, same `severity_level`
inheritance, same `NornirSubTaskError` raise on failure, but `await run_task.astart(self.host)`.

---

## D4: Task/runner colour mismatch (FR-009)

Two directions, two mechanisms.

**Sync `def` task submitted to `AsyncRunner`** → validated **once, up front** in
`AsyncRunner.arun`, before any host fans out. One clear error instead of N identical per-host
failures, and no wasted work.

Detection helper (`nornir/core/task.py`):

```
def is_async_task(fn) -> bool:
    return asyncio.iscoroutinefunction(fn) or asyncio.iscoroutinefunction(getattr(fn, "__call__", None))
```

The `__call__` arm matters because Nornir tasks may be callable class instances, not just functions
(`Task.__init__` takes `Callable[..., Any]`, and `functools.partial` is handled by
`iscoroutinefunction` since 3.8).

**`async def` task reaching a sync runner** (`SerialRunner`, `ThreadedRunner`) → today
`Task.start` calls it, gets a coroutine back, and wraps it as `Result(result=<coroutine object>)`.
The run "succeeds" with garbage results and Python emits a bare
`RuntimeWarning: coroutine ... was never awaited`. Guard in `Task.start`: if the return value is
awaitable, `close()` the coroutine (suppressing the warning) and raise an error naming `AsyncRunner`.

**This is the one behavioural change on the sync path.** It is compatible with FR-002 because the
only affected input is one that was already broken — it produced meaningless results and a warning.
Turning silent garbage into a clear error is the point of FR-009. Flagged explicitly for review.

---

## D5: Bounding concurrency (FR-001, FR-008, US3)

**Decision**: `asyncio.Semaphore(num_workers)` wrapping each host's `astart`, all gathered with
`asyncio.gather`. Results zipped back onto hosts by list position.

```
async def arun(self, task, hosts):
    result = AggregatedResult(task.name)
    sem = asyncio.Semaphore(self.num_workers)      # created inside the loop, not in __init__
    async def one(host): 
        async with sem: return await task.copy().astart(host)
    for host, mr in zip(hosts, await asyncio.gather(*(one(h) for h in hosts))):
        result[host.name] = mr
    return result
```

Three details that matter:

1. **The `Semaphore` is constructed inside `arun`, never in `__init__`.** A semaphore created outside
   a running loop and then reused across `asyncio.run()` calls binds to a dead loop. Constructing it
   per run also makes the runner instance safely reusable, matching `ThreadedRunner` (which builds a
   fresh `ThreadPoolExecutor` per `run`).
2. **`gather` without `return_exceptions=True`, over explicit tasks.** `Task.astart` already catches
   every `Exception` per host and converts it to a failed `Result` (same as the sync path), so
   `gather` normally sees no exceptions. Leaving `return_exceptions` off means anything that does
   escape `astart` propagates immediately instead of being collected into the results.

   > **Correction.** This decision originally claimed that leaving `return_exceptions` off
   > "preserves `gather`'s propagate-and-cancel-children behaviour". That was **wrong**. `gather`
   > does not cancel siblings when a child raises — the Python docs are explicit: "Other awaitables
   > in the `aws` sequence won't be cancelled and will continue to run." Verified empirically. Only
   > cancellation of the *outer* await propagates inward; a child raising leaves its siblings
   > running with their results discarded, and under `run()` the cleanup in `finally` then closes
   > their connections while they are still in flight.
   >
   > The implementation therefore creates explicit tasks, and on any `BaseException` cancels the
   > pending ones and awaits them out before propagating. `asyncio.TaskGroup` is exactly this and
   > would replace the block wholesale, but it is 3.11+ (see D1).
3. **Results keyed off `hosts`, not off `worker_result.host.name`.** `ThreadedRunner` reads the name
   back off the result; `gather` preserves input order, so zipping against `hosts` is equivalent and
   does not depend on the result carrying its host.

**`num_workers` default = 20** (FR-008), matching `ThreadedRunner`. Resolves PRD open question 2:
coroutines are cheap, but the cap exists to protect *devices*, not the client. A user who wants 1000
in flight sets it explicitly; a user who copies a threaded config gets identical fan-out behaviour.

**Alternative rejected**: a worker-pool-and-queue design (N long-lived consumer coroutines pulling
from an `asyncio.Queue`). Marginally lower overhead at very high host counts, meaningfully more code
and more failure modes. Semaphore-plus-gather is the idiomatic answer; revisit only if measured.

---

## D6: `Nornir.arun` sharing orchestration with `run` (Phase 3)

**Decision**: extract the non-concurrent parts of `Nornir.run` into `_prepare_run(...)` (build the
`Task`, dispatch `task_started`, compute `run_on` from `on_good`/`on_failed`, emit the log line) and
`_finalize_run(...)` (`raise_on_error` handling, `failed_hosts` update, `task_completed`). Then `run`
and `arun` are each four lines, differing only in `self.runner.run(...)` vs
`await self.runner.arun(...)`.

`arun` also needs to reject a runner that has no async path — a user who calls
`await nr.arun(...)` while configured with `ThreadedRunner` gets a clear error naming `AsyncRunner`,
not an `AttributeError`.

**Also decided (beyond the PRD's literal entity list)**: `Nornir.aclose_connections()`, a three-line
async mirror of the existing `close_connections()`. Phase 2 gives connections an async *open* path;
without this there is no ergonomic async *close*, and the reference plugin's own integration test
needs one. Recorded here as an addition so a reviewer can strike it.

**Not added**: `Nornir.__aenter__` / `__aexit__`. The PRD does not ask for async context-manager
support, and `try/finally` with `await nr.aclose_connections()` covers it. Deliberately skipped.

---

## D7: The async connection protocol (FR-004) — the one real design tension

The PRD says: *"ConnectionPlugin (existing protocol): gains optional `aopen`/`aclose`."*

**Python `Protocol` has no concept of an optional member.** Adding `aopen`/`aclose` to
`ConnectionPlugin` makes them *required* for structural conformance — every existing third-party
sync connection plugin (netmiko, napalm, scrapli, …) would stop satisfying `ConnectionPlugin` under
mypy. A default body raising `NotImplementedError` does not help: mypy still requires the member to
be present on the implementor. That directly violates the second half of FR-004
("without breaking existing sync plugins") and Constitution VI, which calls out that these Protocols
are satisfied structurally so a signature change "breaks every conforming plugin at once, with no
inheritance error to catch it".

**Decision**: add a **sibling protocol**, `AsyncConnectionPlugin`, with `aopen`/`aclose`/`connection`.
`ConnectionPlugin` is left byte-for-byte unchanged. A plugin may implement either or both. Both
register through the same existing `ConnectionPluginRegister` entry-point group, so there is one
registry and one config surface — nothing changes for users selecting a connection by name.

`Host.aget_connection` fetches the plugin from the register and checks for `aopen` at runtime,
raising a clear error if the named connection is sync-only.

**This satisfies FR-004's requirement while changing its stated mechanism**: the async members are
"optional" because they live in an opt-in protocol rather than as optional members of a protocol
that cannot have any. Flagged prominently for maintainer review and for the spec-alignment check —
it is a mechanism refinement, not a scope change, and the PRD's literal reading is not
implementable without violating its own second clause.

**Alternatives rejected**:

- **Add the members to `ConnectionPlugin` directly** — breaks every third-party sync plugin under
  mypy. Violates FR-004 and Constitution VI.
- **`@runtime_checkable` on a merged protocol** — `runtime_checkable` only checks member *presence*,
  so it would not restore type-check conformance for sync plugins, and `isinstance` against it is
  slower and weaker than the `hasattr(plugin, "aopen")` check that would remain necessary anyway.

### `Host` async connection members

`aget_connection` / `aopen_connection` / `aclose_connections` mirror their sync counterparts,
reusing `get_connection_parameters` and `_get_connection_options_recursively` **unchanged** — all the
inventory-resolution logic is already colour-blind. Only the `conn_obj.open(...)` call becomes
`await conn_obj.aopen(...)`. `self.connections` stays a single dict holding either kind, so
`ConnectionAlreadyOpen` / `ConnectionNotOpen` semantics carry over for free.

---

## D8: The reference async connection plugin (FR-006)

**Decision**: an `AsyncEcho` connection plugin built on `asyncio.open_connection`, talking to a
loopback TCP echo server that the tests start with `asyncio.start_server`. Registered as
`async_echo`.

**Rationale**: the PRD suggests "asyncssh/httpx-backed skeleton", but **both are new runtime
dependencies**, which D1 and Constitution II rule out for core. `asyncio.open_connection` is stdlib
and still exercises *real* non-blocking socket I/O, so the reference proves the whole path
(connect → send → receive → close) rather than mocking it. TCP loopback works on Linux, macOS, and
Windows, satisfying Constitution IV. Consistent with the spec assumption "tested against a
loopback/echo backend — no real devices in CI".

**Alternatives rejected**:

- **asyncssh or httpx** — new runtime dependency for a reference implementation. If a fully realistic
  transport reference is wanted it belongs in an external plugin package, per "capability at the
  edge".
- **A pure in-memory fake with no sockets** — cheaper, but then the reference never proves async I/O
  actually works and stops being a credible template for plugin authors (US5, SC-004).

**Constitution note**: this and `AsyncRunner` are the two new in-tree plugins that Principle II says
require maintainer approval. FR-006 makes both mandatory; the spec records the assumption that
accepting the PRD grants that approval.

---

## D9: Testing approach — `pytest-asyncio` in strict mode

> **Revised 2026-07-25 by maintainer direction** (spec.md → Clarifications). The original decision here
> was to avoid the dependency and drive every async test through `asyncio.run()` in a sync test function.
> That is reversed: `pytest-asyncio` is now the test driver. The superseded reasoning is kept at the
> bottom of this section, because it records a real trade-off rather than a mistake.

**Decision**: add `pytest-asyncio` as a development dependency and use `asyncio_mode = "strict"`, so
every async test carries an explicit `@pytest.mark.asyncio`. The dependency lands **inside PR #1**.

**Governance status**: settled, not a carve-out. Constitution **v1.1.0** (2026-07-26) amended the
dependency policy so that **maintainer approval recorded in the PR** is the gate, and a dedicated issue
or dependency-only PR is explicitly not required — development must not block waiting for one. The
earlier revision of this section reasoned its way around a stricter v1.0.0 rule; that reasoning is now
moot. What still holds: the `uv.lock` diff must contain only `pytest-asyncio` and its transitive
dependencies, and the approval must be recorded in PR #1.

**Rationale**: `pytest-asyncio` is the idiomatic way to test async Python, and it removes the
`asyncio.run(...)`-wrapper boilerplate from every async test in the suite. `strict` mode over `auto`
because it is `pytest-asyncio`'s own default (so behaviour will not shift under a version bump), because
implicit collection changes are exactly the kind of surprise a test suite should not have, and because an
explicit marker mirrors this feature's own explicit-task-colour principle.

**Declaration details**:

- Unpinned (`*`) in the `dev` dependency group — the constitution makes development dependencies unpinned
  except `ruff`.
- `asyncio_mode = "strict"` goes into the existing `[tool.pytest]` table (`pyproject.toml:308`).
- **Gotcha, corrected 2026-07-26 during T004**: the dead-configuration claim below was wrong and cost a
  failed test run. pytest **9.0.3** (what `uv.lock` resolves) reads `[tool.pytest]` as native TOML and
  reports `configfile: pyproject.toml`; the `filterwarnings` entry is **live**. Worse, pytest 9 refuses
  to start when both tables are present: `ERROR: Cannot use both [tool.pytest] (native TOML types) and
  [tool.pytest.ini_options] (string-based INI format) simultaneously.` So there is no live-vs-stale
  decision to make: add `asyncio_mode` to `[tool.pytest]`, do **not** create
  `[tool.pytest.ini_options]`, and leave `filterwarnings` untouched. Test output is unchanged
  (`118 passed, 6 warnings` before and after, warnings byte-identical).
  *Superseded reading*: `[tool.pytest]` is dead configuration because pytest only reads
  `[tool.pytest.ini_options]` — true of pytest ≤8, not of the version this repo runs.

**Consequence — the suite deliberately mixes both styles.** This is forced, not stylistic:

| Test kind | Style | Why |
|-----------|-------|-----|
| Anything awaiting `arun`, `astart`, `arun` subtasks, or an async connection | `@pytest.mark.asyncio async def` | needs a live loop, which is what the plugin provides |
| Anything reached through `nr.run()` — the loop-owning entrypoint | plain sync `def` | `AsyncRunner.run()` calls `asyncio.run()`, which **raises** if a loop is already running |
| The FR-010 loop guard specifically | plain sync `def`, creating the loop by hand | must assert both the no-loop-running and loop-running cases; a plugin-managed test can only ever be the latter |

A `pytest-asyncio`-managed test always has a running loop, so it structurally cannot exercise the
no-loop path. Marking the `nr.run()` tests async would turn every one of them into a
`RunnerInEventLoopError` — the tests would "pass" at asserting the wrong thing. Worth a comment in the
test modules, because it is a non-obvious trap for the next contributor.

**Test shapes**, per the spec's testing decisions (external behaviour, not event-loop internals):

| Level | What | Asserts |
|-------|------|---------|
| Unit | `AsyncRunner` semaphore bounding | peak in-flight ≤ `num_workers` via a counter incremented/decremented inside the task (SC-005) |
| Unit | `AsyncRunner` gather semantics | all hosts present; one failing host does not lose the others; `raise_on_error` unchanged |
| Unit | coroutine-aware `Task` | `await task.arun(subtask)` lands in `MultiResult` identically to sync; `NornirSubTaskError` still raised on failure |
| Unit | colour mismatch | sync task on `AsyncRunner` → clear error; async task on `ThreadedRunner` → clear error, no "never awaited" warning |
| Unit | loop guard | `nr.run()` inside a running loop → error naming `arun()` |
| Integration | reference plugin | open/echo/close against a loopback `asyncio.start_server` |
| E2E | full path | `async def` task over N hosts via `AsyncRunner` → `AggregatedResult` identical in shape to the threaded run of the sync equivalent (SC-002) |
| Non-blocking | `arun` | a heartbeat coroutine on the same loop keeps ticking during the run (SC-003) |

**On the non-blocking assertion**: assert the heartbeat *advanced* (tick count > 1) rather than
asserting wall-clock timing. The existing `test_blocking_task_multithreading` asserts
`delta.seconds == 2`, which is the kind of timing assertion that flakes on loaded CI; the new tests
should not copy that pattern.

**On thread-count (SC-006)**: `threading.active_count()` before vs after, asserting it did not grow
with host count. Cheap and stable — no per-host thread is the actual claim.

### Superseded reasoning (kept for the record)

The original decision avoided `pytest-asyncio` on the grounds that the constitution *then* required
dependency updates to land in their own dedicated pull request, making the dependency an avoidable
coupling, and that every test the feature needs is expressible with `asyncio.run()` — keeping `uv.lock`
untouched and the dependency count at zero. **Half of that premise no longer exists**: constitution
v1.1.0 removed the dedicated-PR requirement. Only the second half — that `asyncio.run()` was sufficient —
remains as a trade-off.

Both halves were true. The maintainer's call weighs the ergonomics of the idiomatic tool above the cost of
one dev dependency, and reads the constitution's "beyond what its own code strictly requires" clause as
permitting it in-PR. Recorded rather than deleted so the trade-off is visible if the dependency ever
becomes a maintenance burden. Note that the *runtime* dependency position is unchanged and still absolute:
`ruamel.yaml` remains Nornir's only runtime dependency, and the anyio rejection in D1 stands untouched.

---

## D10: Documentation (FR-013, Constitution V)

**Decision**:

- New executable notebook `docs/howto/async.ipynb`, listed in `docs/howto/index.rst`, plus its
  `docs/howto/async/config.yaml` + `inventory/hosts.yaml` fixtures, following the existing
  `handling_connections.ipynb` pattern exactly.
- **Cells use `asyncio.run(...)` rather than top-level `await`.** Top-level await works in an IPython
  kernel, but relying on autoawait inside nbval is fragile and the resulting notebook stops being
  copy-pasteable into a plain script. Belt-and-braces for Constitution V's "genuine verified output".
- `docs/plugins/index.rst` gains the async connection-plugin authoring contract (US5, SC-004).
- `docs/configuration/parameters.rst` gains the `async` runner plugin and its `num_workers` option.
- `docs/api/**` is generated by `docs/build_api.sh`, so new modules get API pages automatically —
  no hand-written page needed, but the build must be run.
- `CHANGELOG.rst` entry per phase.
- `docs/adr/0001-async-support.md` written from this document (see the note at the top), which also
  means wiring `docs/adr/` into the Sphinx tree.

**Ruff note**: the `ASYNC` (flake8-async) rule set is already enabled, so blocking calls inside
`async def` are caught by lint in Nornir's own code for free. It does not help user task code — hence
FR-014 documenting the non-blocking contract.

---

## D11: Async connection lifetime vs the loop-per-run entrypoint (FR-015)

**Added after the dual-lens critique (finding E1) — this was a real defect in the first draft.**

The problem: D2 has `AsyncRunner.run()` wrap `asyncio.run()`, creating and destroying an event loop per
call. But `host.connections` **persists across `nr.run()` calls** — that is documented default
behaviour (`docs/howto/handling_connections.ipynb`: "By default, connections are handled
automatically"). So an async connection opened during run #1 caches a `StreamWriter`/transport bound to
a loop that is closed before run #2 starts. Run #2 awaiting on it raises an opaque cross-loop
`RuntimeError` or hangs. Phase 2's whole value — a managed async connection lifecycle — would be
silently broken on Phase 1's entrypoint.

**Decision**, three parts:

1. **`AsyncRunner.run()` closes async connections before its loop exits.** Inside the `asyncio.run(...)`
   call, after the gather completes, await `aclose()` on any async connection opened during that run. The
   loop-per-run path then never leaves cross-loop state behind. Sync connections are untouched — they
   have no loop affinity and their existing cross-run caching keeps working.
2. **`Host` records which loop a connection was opened under**, and `aget_connection` raises
   `ConnectionLoopMismatchError` naming `arun()` if the cached connection belongs to a different loop.
   A guard rail for the case where part 1 is bypassed (a user calling `host.aopen_connection` directly),
   and it converts an opaque failure into an actionable one.
   Store the loop as a weak reference or compare `id(loop)` — do **not** hold a strong reference to a
   closed loop, or the runner will pin dead loops in memory for the process lifetime.
3. **`arun()` is documented as the way to reuse connections across calls**, because the caller owns one
   long-lived loop there and the constraint does not exist.

This is the main engineering argument for the 1 → 3 → 2 delivery order: Phase 3 provides the entrypoint
where connection reuse is natural, so Phase 2 lands on solid ground.

**Alternatives rejected**:

- **Document the constraint and do nothing else** — leaves the default, documented Nornir usage pattern
  (automatic connection handling) broken for async users, discoverable only as a confusing runtime error.
- **Cache connections per-loop instead of per-host** — a second cache keyed on loop identity, with
  `ConnectionAlreadyOpen` semantics to reconcile across two caches. More machinery, more edge cases, and
  it makes leaked connections *more* likely rather than less.
- **Keep one long-lived loop alive inside `AsyncRunner` across `run()` calls** — this is the tempting
  one, and it is wrong: it means a background loop (and the thread question that follows) living in a
  library object with no defined lifetime, no way to know when to close it, and cleanup that depends on
  garbage collection.

---

## D12: Nornir's own internal tasks are synchronous (FR-016)

**Added after the dual-lens critique (finding P8) — also a real defect in the first draft.**

`Nornir.close_connections` (`nornir/core/__init__.py:160-164`) defines a **sync** inner task and
submits it through `self.run(...)`. `Nornir.__exit__` calls it. So under D4's colour check,
`with InitNornir(...) as nr:` would raise `SyncTaskOnAsyncRunnerError` on exit for every user with the
async runner configured — the most idiomatic usage pattern in Nornir, broken by the framework's own
housekeeping tripping the guard meant for user mistakes.

**Decision**: `close_connections` becomes colour-aware. When the configured runner exposes `arun`, it
dispatches an `async def` inner task that awaits `host.aclose_connections()` (which also closes sync
connections) instead of the sync one. `__exit__` needs no change — it keeps calling
`close_connections()`, which keeps being synchronous from the caller's perspective because
`AsyncRunner.run` owns the loop.

```
def close_connections(self, on_good=True, on_failed=False) -> None:
    if hasattr(self.runner, "arun"):
        async def close(task): await task.host.aclose_connections()
    else:
        def close(task): task.host.close_connections()
    self.run(task=close, on_good=on_good, on_failed=on_failed)
```

`aclose_connections` (Phase 3, D6) is the async-caller equivalent and shares the same inner task.

**The general principle this establishes**: FR-009's colour rule governs **user** tasks. Nornir's own
internal tasks must adapt to the configured runner, not be rejected by it. Any future internal task
added to core must follow the same pattern — worth a comment at the dispatch site so the next person
adding one does not reintroduce the bug.

**Alternative rejected**: relax the colour check to accept sync tasks on the async runner and run them
inline. That would fix this symptom by discarding FR-009's first half and the spec's explicit-colour
assumption, and it would silently accept the blocking-call-in-async mistake the feature is trying to
make visible. Fixing the caller is correct; weakening the check is not.

---

## Open risks carried into the plan

| Risk | Handling |
|------|----------|
| The cited ADR does not exist; some original design intent may be lost | Reconstructed above; writing the ADR is a Phase 1 task. If the original surfaces, reconcile. |
| FR-004's literal mechanism is not implementable (D7) | Sibling protocol; flagged for maintainer review and the alignment check. |
| `Task.start` refactor touches the hottest path in the codebase | Pure refactor, existing suite is the gate (SC-001); no behavioural change except the D4 guard. |
| Two new in-tree plugins need maintainer approval per Constitution II | Recorded as an assumption in the spec; FR-006 mandates them. |
| Windows event-loop policy differences (Proactor default on 3.8+) | Reference plugin uses TCP loopback only — supported on all three platforms. No subprocess or signal APIs, which are where the Proactor gaps actually are. |
| `num_workers=20` may disappoint the "thousands of hosts" story on first try | Documented prominently in the async howto, which **leads** with the high-concurrency example. `arun` logs the effective cap at debug (FR-017) so the cause is discoverable, and SC-009 makes "no worse than threaded at equal concurrency" falsifiable. |
| Every existing third-party processor blocks the event loop, since printing results is what processors do — FR-014's "hooks must be non-blocking" describes no processor that exists today | Documented as a consequence, not just a contract: existing processors keep working, and one doing slow I/O throttles an async run. This is the honest motivation for Phase 4. |
| Check-then-act race across the `await` in `aget_connection`: two coroutines opening the same host+connection concurrently both pass the `not in self.connections` test | Documented as unsupported, with a clear error rather than a confusing `ConnectionAlreadyOpen`. A per-host `asyncio.Lock` would fix it properly but puts loop-bound state on `Host`, which is precisely the D11 bug — so not now. Mark the ceiling and the upgrade path at the code site. |
| One host raising `BaseException` (not `Exception`) escapes `astart`, and `gather` then cancels siblings and discards the whole `AggregatedResult` | Accepted: exact parity with `ThreadedRunner`, where the same escape surfaces from `future.result()`. Recorded so it is a known property at review rather than a surprise. |
| `docs/adr/` is outside the Sphinx toctree, so adding a page there produces an orphan-document warning and `make docs` is a required gate | The toctree edit is an explicit task, not an implied one. |
