# ADR 0001: Async support in the Nornir core

- **Status**: Accepted
- **Date**: 2026-07-26
- **Deciders**: Nornir maintainers
- **Supersedes**: nothing
- **Sources**: `specs/001-async-core-support/` (spec.md, plan.md, research.md D1–D12)

## Context

Nornir's concurrency has always been threads. `ThreadedRunner` submits one `task.copy().start` per
host to a `ThreadPoolExecutor` and defaults to 20 workers. That model is simple, debuggable with
stock Python tooling, and correct — and it is bounded by the cost of an OS thread. Fanning out to
several thousand devices means several thousand stacks, and the memory, scheduler pressure and
context-switching that come with them. Meanwhile the network-automation ecosystem around Nornir has
been growing async transports (`asyncssh`, `httpx`, `scrapli`'s async driver, async gNMI clients)
that Nornir could not drive without wrapping each one back into a thread.

There is a second, sharper problem. Nornir is increasingly embedded inside applications that already
own an event loop — a FastAPI service, a bot, an async test suite. From inside such a loop there is
no correct way to call a blocking `nr.run()`: you either block the loop for the duration of the run
or you push the whole thing onto a thread and lose the loop you were trying to cooperate with.

The constraints that shaped the answer are not negotiable:

- **Constitution I** — no DSL, no interpreter layer. Async has to be plain Python that a user can
  step into with `pdb`.
- **Constitution II** — the core owns inventory, dispatch/concurrency, and the plugin registry, and
  it must not take a new runtime dependency to serve one plugin's use case. `ruamel.yaml` is the
  only runtime dependency and stays that way.
- **Constitution VI** — the public plugin contracts are `typing.Protocol` definitions satisfied
  *structurally*. Changing one breaks every conforming third-party plugin at once, at the user's
  runtime, with no inheritance error to catch it.
- The support matrix starts at **Python 3.10**, so `asyncio.TaskGroup` (3.11+) is unavailable.

The one genuinely load-bearing fact from reading the source: **`Nornir.run` contains no concurrency
logic at all.** It builds a `Task`, computes which hosts to run on, calls `self.runner.run(...)`, and
handles `raise_on_error`. Concurrency lives entirely behind the runner seam. That is what makes
everything below an addition rather than a rewrite.

## Decision

Add async as an **additive capability behind the existing runner seam**, delivered in phases, with
no change to any existing signature or behaviour.

### 1. `AsyncRunner`, a runner plugin with two entrypoints

`AsyncRunner` is registered in the existing `nornir.plugins.runners` entry-point group under the
name `async`, so it is selected exactly like `serial` and `threaded`. It exposes:

- `run(task, hosts) -> AggregatedResult` — satisfies the unchanged `RunnerPlugin` protocol.
  Internally `asyncio.run(...)`. **It owns the loop.**
- `arun(task, hosts) -> AggregatedResult` — the real async implementation, awaited directly by
  `Nornir.arun`.

Concurrency is `asyncio.Semaphore(num_workers)` around each host, all gathered with
`asyncio.gather`. The semaphore is constructed **inside** `arun`, never in `__init__`: a semaphore
binds to the loop running when it is created, so one built in `__init__` would be tied to a dead
loop on the second run. `gather` is used *without* `return_exceptions=True`, because `astart`
already converts per-host failures into failed `Result`s, and leaving propagation on is what makes
cancelling the outer `await` cancel the in-flight hosts instead of orphaning them.

`num_workers` defaults to **20**, matching `ThreadedRunner`. Coroutines are cheap; the cap is not
there to protect the client, it is there to protect the *devices*. A user who wants a thousand
sessions in flight asks for it explicitly, and a user who ports a threaded configuration across gets
identical fan-out.

### 2. `Task.astart` / `Task.arun`, sharing semantics with the sync path

`Task.start` is ~60 lines of which exactly one differs in the async version. The rest — processor
dispatch, `NornirSubTaskError` versus bare `Exception` handling, traceback logging, severity
defaulting, result insertion — is identical. That shared logic is factored into private helpers
(`_start_before`, `_start_result`, `_start_exception`, `_start_after`) and both `start` and `astart`
are thin wrappers over them. Two independent copies of task-failure semantics is exactly the
duplication that drifts: a fix applied to one path silently skips the other.

### 3. `Nornir.arun` and `Nornir.aclose_connections`

The non-concurrent parts of `Nornir.run` are extracted into `_prepare_run` and `_finalize_run`, after
which `run` and `arun` differ only in `self.runner.run(...)` versus `await self.runner.arun(...)`.
`arun` rejects a runner with no async path up front with `RunnerNotAsyncError`, rather than letting
an `AttributeError` surface.

`Nornir.__aenter__`/`__aexit__` are deliberately **not** added: `try`/`finally` with
`await nr.aclose_connections()` covers the case, and nothing asked for more.

### 4. `AsyncConnectionPlugin` as a sibling protocol

`ConnectionPlugin` is left byte-for-byte unchanged. A new sibling protocol,
`AsyncConnectionPlugin`, carries `aopen`/`aclose`/`connection`. A plugin may implement either or
both, and both register through the same `ConnectionPluginRegister` and the same entry-point group,
so there is one registry and one config surface. `Host` grows `aopen_connection`, `aget_connection`,
`aclose_connection` and `aclose_connections`, reusing the existing — entirely colour-blind —
inventory-resolution code.

### 5. Explicit task/runner colour, checked in both directions

A sync `def` task on `AsyncRunner` raises `SyncTaskOnAsyncRunnerError`, validated **once** in `arun`
before any host fans out. An `async def` task on a synchronous runner raises
`AsyncTaskOnSyncRunnerError` from `Task.start`, after closing the coroutine so the
`RuntimeWarning: coroutine ... was never awaited` never fires.

The second direction is the **only behavioural change to the synchronous path** in this work.
Previously such a task produced `Result(result=<coroutine object>)` — a run that reported success
with a meaningless result plus a stray warning at some unrelated later point. The only affected
input was already broken; turning silent garbage into a clear error is the point.

Nornir's *own* internal tasks are exempt from the colour rule and adapt to the configured runner
instead. `Nornir.close_connections` dispatches an `async def` inner task when the runner exposes
`arun`. Without this, `with InitNornir(...) as nr:` — the most idiomatic usage in Nornir — would
raise `SyncTaskOnAsyncRunnerError` on exit for every async user, the framework's own housekeeping
tripping a guard meant for user mistakes.

### 6. Loop-per-run, and what that means for connections

`nr.run()` creating and destroying a loop per call collides with `host.connections` persisting
across calls: an async connection cached in run #1 holds a transport bound to a loop closed before
run #2 starts. Three parts fix it:

1. `AsyncRunner.run()` closes the async connections opened under its own loop before that loop is
   torn down. `arun` deliberately does **not**, because its caller owns the loop.
2. `Host` records (weakly) which loop each async connection was opened under, and `aget_connection`
   raises `ConnectionLoopMismatchError` on a cross-loop reuse instead of hanging or producing an
   opaque `RuntimeError`.
3. `arun()` is documented as the supported way to hold connections across calls.

Synchronous connections have no loop affinity and are untouched; their cross-run caching keeps
working exactly as documented.

### 7. Stdlib only

`asyncio` from the standard library. No `anyio`, no `asyncssh`, no `httpx`. The reference async
connection plugin, `AsyncEcho`, is built on `asyncio.open_connection` against a loopback TCP echo
server — stdlib, real non-blocking socket I/O rather than a mock, and portable across Linux, macOS
and Windows.

### 8. Deferred: async processor hooks

Processor hooks stay synchronous and run inline on the loop. Native async hooks (the source PRD's
Phase 4) are **deferred**, not rejected. See Consequences.

## Consequences

### Good

- `nr.run()` keeps its exact signature and behaviour. Selecting the async runner is the only change
  a user makes. Every existing task, processor, inventory plugin and connection plugin is unaffected.
- Concurrency scales with memory for coroutines instead of memory for stacks, and no OS thread is
  created per host.
- Nornir can be `await`ed from inside an application's own loop, which was previously impossible.
- The async path was implementable with zero new runtime dependencies, so Constitution II's
  dependency gate was never crossed.
- Because `arun` existed from the first phase as the real implementation, `Nornir.arun` was a thin
  addition later rather than a rework.

### Bad, or at least costly

- **There are now two of several things**: `run`/`arun` on `Nornir`, `start`/`astart` and `run`/`arun`
  on `Task`, `open`/`aopen` on connections. Shared private helpers keep the *semantics* single, but
  the API surface is genuinely larger and three different `arun`s exist, with different signatures
  (`Nornir.arun` and `Task.arun` take a task function; `AsyncRunnerPlugin.arun` takes a `Task`
  object). This is documented side by side in the plugin-authoring guide precisely because it is
  confusing.
- **Every existing third-party processor blocks the event loop**, because printing results is what
  processors do and `print` is blocking I/O. They all keep working and `print` is fast enough not to
  matter, but a processor doing slow I/O in a hook throttles an entire async run. This is the honest
  motivation for the deferred Phase 4, and it is documented as a consequence rather than buried as a
  contract clause.
- **Trio users are not served.** If wanted, an `anyio`-based runner belongs in an external plugin
  package — which is what the runner seam is for.
- `asyncio.TaskGroup` would express the fan-out better than `gather` plus a semaphore, but it is
  3.11+. Revisit when 3.10 is dropped.
- A check-then-act race exists across the `await` in `aget_connection` if two coroutines open the
  same host+connection concurrently. Documented as unsupported with a clear error. A per-host
  `asyncio.Lock` would fix it properly, but that puts loop-bound state on `Host`, which is the very
  bug section 6 exists to prevent.
- One host raising `BaseException` (not `Exception`) escapes `astart`, and `gather` then cancels its
  siblings and discards the whole `AggregatedResult`. This is exact parity with `ThreadedRunner`,
  where the same escape surfaces from `future.result()`. Recorded as a known property.

### Neutral

- Additive only, so the work is MINOR-eligible under semantic versioning. No upgrade guide is needed.
- `pytest-asyncio` was added as a **development** dependency in `asyncio_mode = "strict"`. The
  runtime dependency position is unchanged.

## Alternatives considered

### A parallel `AsyncNornir` class

Ship `AsyncNornir` alongside `Nornir`, with async equivalents of `run`, `filter`, `close_connections`
and the rest, and let users pick one at construction time.

**Rejected.** It is the largest possible answer to the smallest possible seam. `Nornir.run`
contains no concurrency logic — it delegates entirely to the runner — so an `AsyncNornir` would be a
near-verbatim copy of a class whose only differing line is `self.runner.run(...)`. Everything else it
duplicates (`filter`, `with_processors`, `with_runner`, `_clone_parameters`, dry-run and failed-host
bookkeeping) is colour-blind and has no async character at all.

The cost is not the initial diff, it is the permanent fork. Every future change to inventory
filtering, processor dispatch or result handling has to be made twice, by someone who remembers the
second copy exists. This is the same argument that made `Task.astart` share `start`'s helpers rather
than copy them, applied one level up, and the failure mode is the same: a fix lands on one path and
silently skips the other.

It is also worse for users. `filter()` returns a new object, so the class split propagates through
every helper anyone writes: functions taking "a Nornir" now take one of two unrelated types with no
common base (they are not `Protocol`s), and the whole third-party ecosystem — processors, task
libraries, inventory tooling — has to decide which it supports, or support both. And a user who
wants async for one call and threads for another would have to build two objects over the same
inventory instead of calling `with_runner`.

A single `Nornir` with two methods is strictly less code, strictly less to keep in sync, and leaves
the object model that every plugin is written against exactly as it is.

### An async-first facade with a sync wrapper

Make async the real implementation throughout and generate the synchronous API as a thin wrapper
that drives a loop — `def run(...)` becomes `asyncio.run(self.arun(...))` all the way down, and the
threaded runner becomes an async runner using `to_thread`.

**Rejected**, and it is the alternative that is most tempting on paper, because it is what a project
starting today would do.

The blocking objection is that it inverts the risk on the path that carries all of Nornir's existing
users. Every synchronous run — including every user who has never heard of async and never will —
would start paying for loop creation and teardown, and would acquire an event loop in its traceback
between the user's `nr.run()` and the user's task. Constitution I requires that a user can drop
`import pdb; pdb.set_trace()` into a task and step into real user code, and that tracebacks point at
user code rather than an interpreter layer. An asyncio frame sandwich is not a DSL, but it is exactly
the kind of layer that principle exists to keep out of the debugging path.

Worse, it makes the loop-ownership problem universal instead of local. Under the chosen design, only
users who select `AsyncRunner` can hit "cannot call `nr.run()` from inside a running event loop".
Under an async-first facade, *every* Nornir user hits it the moment they call `nr.run()` from a
notebook, a Jupyter kernel, an async test, or any application with a loop — including users who
gained nothing from async. That is a breaking change to `nr.run()`'s behaviour, which FR-002 forbids
outright and which no amount of internal elegance pays for.

It also drags the synchronous runners somewhere they do not belong. `ThreadedRunner` reimplemented as
`asyncio.to_thread` over an async core is more machinery doing the same job, with the thread pool now
owned by a loop rather than by a `with` block. And none of it is free to build: it is a rewrite of the
hottest code path in the library, guarded by the same test suite that a purely additive change is
guarded by, with far more surface for it to be wrong.

The chosen design gets the same end state for async users while the synchronous path keeps executing
the same code it always did — no loop, no wrapper, no new frames.

### `unasync`-style code generation

Write the async implementation once and mechanically generate the synchronous one — strip `async`
and `await`, rewrite `aopen` to `open`, `astart` to `start` — as `urllib3` and `httpcore` do with
`unasync`.

**Rejected.** This is the alternative a future maintainer is most likely to propose, so it is worth
answering properly rather than dismissing.

It is a real technique and it genuinely solves "one implementation, two colours" for the projects
that use it. Those projects share a property Nornir does not: their sync and async paths are
*token-for-token identical* apart from the async keywords, because they are protocol implementations
over a socket. Nornir's are not. `ThreadedRunner` uses a `ThreadPoolExecutor` and futures;
`AsyncRunner` uses a semaphore and `gather`. There is no mechanical rewrite from one to the other —
they are different algorithms that happen to have the same signature. `Task.start` and `Task.astart`
*are* close enough, but they are already down to about twelve lines each over shared helpers, so
codegen would be solving a problem measured in single-digit duplicated lines.

The costs are concrete. The generated file has to be committed (or generated at build time, which
means a build step where there is currently none, and a new dev dependency, and one more thing that
can be stale in a checkout). A user's traceback then points at generated code. A user stepping
through with `pdb` steps through generated code. A contributor who fixes the generated file — which
is the natural instinct, because it is the file in the traceback — has their fix silently reverted by
the next generation run. Every one of those is a direct hit on Constitution I, which exists to keep
Nornir debuggable with stock Python tooling.

And it is backwards for this codebase. `unasync` generates *sync* from *async*, so adopting it means
the synchronous code — the code every current user runs — becomes the derived artifact, which is the
async-first facade's risk inversion with a code generator bolted on. Nornir is a library whose whole
pitch is "it is just Python you can step into". Generated Python is a poor fit for that pitch, and
the duplication it would remove here is about a dozen lines.

### Adding `aopen`/`aclose` directly to `ConnectionPlugin`

The source PRD's literal wording: "ConnectionPlugin (existing protocol): gains optional
`aopen`/`aclose`".

**Rejected as not implementable.** `typing.Protocol` has no notion of an optional member. Adding
`aopen`/`aclose` makes them *required* for structural conformance, so every existing third-party
synchronous plugin — netmiko, napalm, scrapli — stops satisfying `ConnectionPlugin` under mypy. A
default body raising `NotImplementedError` does not help: mypy still requires the member to be
present on the implementor. That breaks the PRD's own second clause ("without breaking existing sync
plugins") and Constitution VI. `@runtime_checkable` on a merged protocol does not help either — it
checks member *presence* only, so it restores nothing for type checking, and `isinstance` against it
is slower and weaker than the `hasattr` check that would still be needed.

The sibling protocol keeps the async members genuinely opt-in, which is what "optional" has to mean
for a `Protocol`. This is a refinement of the PRD's mechanism, not of its scope.

### Running the loop on a background thread so `run()` works inside a loop

Have `AsyncRunner.run()` start a loop on a worker thread, so it succeeds even when the caller
already has one running.

**Rejected as cleverness.** It hides a thread inside the feature whose selling point is that there
are no threads, it gives two different answers to "which loop am I on", and it replaces a clear
error with surprising cross-loop behaviour. `nest_asyncio` and loop patching are rejected on the
same grounds. Refusing loudly and naming `arun()` in the message is the correct answer.

### A worker-pool-and-queue design instead of semaphore-plus-gather

N long-lived consumer coroutines pulling hosts off an `asyncio.Queue`.

**Rejected for now.** Marginally lower overhead at very high host counts, meaningfully more code and
more failure modes. Semaphore-plus-gather is the idiomatic answer. Revisit only if measured.

### Keeping one long-lived loop alive inside `AsyncRunner` across `run()` calls

Would make async connections survive between `nr.run()` calls without any of section 6's machinery.

**Rejected.** It means a background loop — and the thread question that immediately follows —
living inside a library object with no defined lifetime, no signal for when to close it, and cleanup
that depends on garbage collection. Closing async connections at the end of the run is smaller,
explicit, and leaves nothing behind.

### Documenting the connection-lifetime constraint and doing nothing else

**Rejected.** Automatic connection handling is Nornir's documented default. Leaving it broken for
async users, discoverable only as a confusing cross-loop `RuntimeError`, is not a documentation
problem.

### Async processor hooks in this work

**Deferred, not rejected.** Adding `atask_started`/`atask_instance_completed` and friends means a
second protocol surface for every processor author, and it should be designed against real evidence
of hooks that actually need to await — which does not exist yet, because no processor has ever been
able to. The honest position is recorded above under Consequences: today every processor blocks the
loop, they all keep working, and one doing slow I/O throttles an async run. When that becomes a
measured problem rather than a theoretical one, it gets its own ADR.
