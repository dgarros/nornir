# PRD: Task Library (async-aligned)

Status: Draft for maintainer discussion — Owner: Damien Garros — Date: 2026-07-26 — Type: Light PRD. Not an approved design.
Supersedes: the "PRD: Task Library" tab (2026-07-21), which was written before async support landed in the core.
Baseline: async support as merged (`specs/001-async-core-support`) — `Nornir.arun`, `AsyncRunner`, `AsyncConnectionPlugin`, `Host.aget_connection`, task **colour** enforcement.

## Delta vs. the pre-async PRD

The problem, the primitives and the phasing are unchanged. One new axis runs through all of them: **colour**. A Nornir task is now either sync (`def`) or async (`async def`), the runner enforces the match (`SyncTaskOnAsyncRunnerError` / `AsyncTaskOnSyncRunnerError`), and connections come in two colours too. So:

1. A task **contract** stays colour-neutral; an **implementation** has a colour.
2. The registry key gains colour: `(name, platform, connection, colour)`.
3. `run_task` gains an async counterpart `arun_task`, mirroring `run`/`arun` exactly.
4. "No implementation for this host" splits into two distinct, differently-actionable conditions: *nothing registered at all* vs. *registered in the other colour*.
5. Preflight coverage (`on_missing="fail_run"`) checks colour, not just `(platform, connection)`.
6. The library inherits async's connection-lifetime and event-loop-binding rules rather than re-solving them.

## Problem Statement

A Nornir task today is a plain callable (`task(task, **kwargs) -> Result`) with no declared inputs, no declared outputs, and no awareness of the device it runs against. To perform one logical operation — say "get the running config" — across a mixed fleet of Cisco IOS, Arista EOS and Juniper Junos, the automation engineer must hand-write `if host.platform == ...` dispatch or import a different vendor task per platform, and must discover each task's input/output shape by reading source. This multi-vendor burden is re-solved in every script, and there is no shared contract that lets vendor implementations be swapped, discovered, or validated against one another.

Async support widens the gap. The fleet is now heterogeneous along a second axis: a vendor package may ship a sync implementation, an async one, or both. Hand-written dispatch has to branch on colour as well as platform, and there is no way for a caller to know, before running, whether a given task can be driven from the async path at all.

## Solution Overview

Introduce a **Task Library**: a task is defined once as a *contract* — a name, a Pydantic input model, a Pydantic output model, and a Protocol — and anyone can register vendor-specific *implementations* against it. An implementation's colour is derived at registration from the function itself (`is_async_task`), never hand-declared.

The engineer calls `nr.run_task(...)` from sync code or `await nr.arun_task(...)` from inside an event loop, with a typed input. Nornir resolves, per host, the implementation matching `(platform, resolved_connection, required_colour)` from a *registry*, runs it through the existing runner and processors, validates the result against the output model, and returns typed results in the usual `AggregatedResult`.

The entry point the caller used determines the required colour — Nornir never sniffs, never adapts, and never silently bridges colours. A host with no matching implementation fails cleanly (per-host by default; the whole run can be gated up front as an opt-in), and the message says *why*: nothing registered, or registered only in the other colour.

The result: write once, run multi-vendor, run sync or async, with a real contract on both ends.

## User Stories

1. As an automation engineer, I want to call one named task across a mixed-vendor fleet, so that I don't hand-write platform dispatch in every script.
2. As an automation engineer, I want a task's inputs and outputs to be typed and validated, so that I catch malformed calls before touching a device and get real attributes back instead of an untyped blob.
3. As an automation engineer, I want a host with no registered implementation to fail with a clear message rather than crash the run, so that partial coverage is a known, handled state.
4. As an automation engineer running a change, I want the option to abort the entire run up front unless every target has an implementation, so that I never half-apply a change across a fleet.
5. As an automation engineer with a heterogeneous fleet, I want each host to select its own transport, so that a box that only speaks netmiko and one that prefers scrapli can run the same task in one call.
6. As an implementation author, I want to register a task for a (platform, connection) pair via package entry points, so that installing my package makes it available automatically.
7. As an implementation author, I want a single stable contract to build against, so that my implementation is interoperable with others for the same task.
8. As a maintainer, I want the new surface to reuse the existing runner, processors and result aggregation, so that the change doesn't fork the execution core.
9. **(async)** As an engineer already inside an event loop, I want to await a library task the same way I await `nr.arun`, so that the task library is usable from an async application without a thread bridge.
10. **(async)** As an engineer whose fleet is half-migrated, I want a host that has only a sync implementation to tell me exactly that when I run on the async path, so that I know to install an async implementation rather than debug a dispatch miss.
11. **(async)** As an implementation author, I want to ship a sync and an async implementation of the same contract side by side under one task name, so that my package serves both kinds of caller.

## User Journeys (prioritised)

### P1 — Typed, dispatched single task (both colours)

- Journey: define a task contract, register two vendor implementations, and run it once across a mixed fleet, getting typed per-host results with graceful failure for uncovered hosts. Do it from sync code with `ThreadedRunner`, and from async code with `AsyncRunner`.
- Acceptance: **Given** an inventory of `ios` and `eos` hosts and a registered `get_config` task with implementations for both, **When** the engineer runs the task across all hosts via `run_task` (sync runner) or `await arun_task` (async runner), **Then** each host's result validates against the output model, and any host with no implementation for its `(platform, connection, colour)` returns a failed `Result` with a clear message — no crash, and no coroutine leaked or unawaited.

### P2 — Preflight / all-or-nothing run

- Journey: before a change-bearing run, validate implementation coverage — including colour — across all targets and abort before execution if any host is uncovered.
- Acceptance: **Given** a fleet where one host's `(platform, connection)` has no implementation in the colour being run, **When** the engineer runs a task with `on_missing="fail_run"`, **Then** no device is contacted and the call raises with the list of uncovered hosts and, per host, whether the gap is "not registered" or "wrong colour".

### P3 — Heterogeneous transports via `preferred_connection`

- Journey: run one task across a fleet with no run-level connection, each host resolving its own preferred transport from the inventory.
- Acceptance: **Given** hosts declaring different `preferred_connection` values (inherited via groups/defaults), **When** the engineer runs a task without a run-level connection, **Then** each host runs the implementation matching its own resolved connection.

Note: `preferred_connection` is delivered in v1 (it is the mechanism P3 depends on), but the P3 journey — driving a fully heterogeneous fleet in one call — is the lowest priority slice to prove.

## Functional Requirements

- **FR-001**: The system MUST allow a task to be defined by a name, a Pydantic input model, a Pydantic output model, and a Protocol. The contract MUST be colour-neutral — one contract serves sync and async implementations alike.
- **FR-002**: The system MUST provide a registry that maps `(name, platform, connection, colour)` to an implementation, populated by explicit registration and by package entry points.
- **FR-003**: The registry MUST derive an implementation's colour from the callable itself (`nornir.core.task.is_async_task`) at registration time. Colour MUST NOT be a hand-supplied argument that can disagree with the function.
- **FR-004**: Users MUST be able to invoke a library task by name via `Nornir.run_task` with a typed input instance.
- **FR-005**: Users MUST be able to invoke a library task by name via `await Nornir.arun_task`, with a signature identical to `run_task`'s. `arun_task` MUST raise `RunnerNotAsyncError` when the configured runner has no `arun`, exactly as `arun` does.
- **FR-006**: The required colour MUST be determined solely by the entry point the caller used — `run_task` requires sync, `arun_task` requires async. The system MUST NOT infer colour from the registry contents, and MUST NOT bridge colours implicitly (no `asyncio.run`, no `asyncio.to_thread`, no loop nesting).
- **FR-007**: The system MUST validate the input against the task's input model once, before contacting any device and before any host is dispatched, rejecting malformed calls.
- **FR-008**: The system MUST resolve the implementation per host using `(host.platform, resolved_connection, required_colour)`.
- **FR-009**: The system MUST resolve connection by precedence: explicit run-level argument, then the host's `preferred_connection`, then a graceful per-host failure.
- **FR-010**: The system MUST validate each implementation's return value against the task's output model and expose the typed instance on the result.
- **FR-011**: The system MUST report a host with no matching implementation as a failed result with an actionable message, without aborting the run (default behaviour). The message MUST distinguish *no implementation registered for `(platform, connection)`* from *an implementation is registered but only in the other colour*, and in the latter case name the corrective action (switch entry point, or install an implementation of the needed colour).
- **FR-012**: Users MUST be able to opt into all-or-nothing preflight (`on_missing="fail_run"`) that aborts before execution if any target lacks an implementation in the required colour. (P2)
- **FR-013**: The system MUST support a `preferred_connection` host attribute that is inherited through groups and defaults and included in inventory serialization.
- **FR-014**: `run_task` and `arun_task` MUST execute through the existing runner and processors and return an `AggregatedResult`, preserving `failed`, `failed_hosts` and `raise_on_error()`.
- **FR-015**: The per-host task the dispatcher hands to the runner MUST match the runner's colour, so that the runner's own colour guard never fires on Nornir-generated work. (Precedent: `Nornir.close_connections` dispatching on `hasattr(self.runner, "arun")`.)
- **FR-016**: An async implementation MUST obtain its transport via `await host.aget_connection(...)` and a sync implementation via `host.get_connection(...)`. The dispatcher MUST NOT open connections on the implementation's behalf, and MUST NOT hold loop-bound state (semaphores, locks, queues, cached connections) across calls.
- **FR-017**: `ConnectionNotAsync` and `ConnectionLoopMismatchError` raised inside an implementation MUST surface as that host's failed `Result` with their own message intact, not be rewritten or swallowed by the dispatcher.

## Key Entities

- **Task (contract)** (new): named unit defined by input model, output model, and a Protocol. Colour-neutral. Owned by the task author; the stable interface implementations build against.
- **Implementation** (new): a concrete realization of a contract for one `(platform, connection, colour)` triple. Owned by the vendor/driver package. A package may ship both colours for the same `(platform, connection)`.
- **TaskRegister** (new): registry keyed by `(name, platform, connection, colour)`. Mirrors the existing `PluginRegister` pattern and its entry-point `auto_register()` mechanism. Colour is derived, not declared (FR-003).
- **Host / Group / Defaults**: gain a `preferred_connection` attribute using the existing recursive inheritance machinery.
- **Nornir object**: gains `run_task` and `arun_task` — two new lasting public API surfaces, related exactly as `run` and `arun` are.
- **AggregatedResult / Result**: reused unchanged as the envelope; `Result.result` now carries a validated Pydantic output model as its payload.

## Edge Cases

- A host's `(platform, connection)` pair has no registered implementation in any colour → graceful per-host failure (default) or preflight abort (P2).
- **A host's `(platform, connection)` is registered, but only in the colour the caller did not ask for** → graceful per-host failure naming both the available colour and the fix. This is the dominant real-world case during the ecosystem's async migration, and the one worst served by a generic "no implementation" message.
- `arun_task` called with a sync-only runner configured → `RunnerNotAsyncError` before any host is dispatched.
- `run_task` called from inside a running event loop with `AsyncRunner` configured → `RunnerInEventLoopError` from the runner, unchanged; the dispatcher adds nothing.
- Input fails Pydantic validation → the whole call is rejected before any device is contacted, on both entry points.
- An implementation returns a value that fails output-model validation → that host's result is marked failed with the validation error. On the async path this validation runs on the caller's loop thread; see the ceiling in Assumptions.
- An async implementation returns a non-awaited coroutine, or a sync implementation returns an awaitable → the existing colour guards in `Task.start` / `Task.astart` apply unchanged; no coroutine is left unawaited.
- A cached connection exists in the wrong colour for the implementation → `ConnectionNotAsync` surfaces as that host's failure (FR-017).
- A cached async connection was opened under a different event loop (e.g. a second `asyncio.run` reusing the same inventory) → `ConnectionLoopMismatchError` surfaces as that host's failure, unchanged from the async baseline.
- Two packages register different implementations for the same `(name, platform, connection, colour)` → registration conflict, surfaced like the existing `PluginAlreadyRegistered` behaviour. The *same* `(name, platform, connection)` in two different colours is **not** a conflict.
- No run-level connection and a host has no `preferred_connection` → graceful per-host failure with a clear message.
- Empty inventory, or a run where every host is uncovered → completes with an all-failed `AggregatedResult` (default) or aborts (P2).

## Success Criteria

- **SC-001**: An engineer can run one logical operation across a fleet of two or more platforms in a single call with zero hand-written platform-dispatch branches.
- **SC-002**: The same call, written once, works from sync code via `run_task` and from an event loop via `await arun_task`, with zero hand-written colour-dispatch branches in user code.
- **SC-003**: A malformed task input is rejected before any device is contacted, 100% of the time, on both entry points.
- **SC-004**: For every host in a run, the returned payload is either an instance of the task's output model or a failed result carrying an actionable message — never an unvalidated value, never a coroutine object.
- **SC-005**: When a host's only registered implementation is the wrong colour, the failure message names the available colour and the corrective action. Verified by test, not by review.
- **SC-006**: A run against a fleet where one or more hosts lack an implementation never aborts unexpectedly in default mode, and never contacts any device in preflight mode.
- **SC-007**: A new vendor implementation becomes available to `run_task` / `arun_task` on package install, with no changes to the calling code.
- **SC-008**: `await nr.arun_task(...)` does not block the caller's event loop: other coroutines on that loop continue to be scheduled while it is in flight.
- **SC-009**: No per-host OS thread is created on the `arun_task` path.

## Implementation Decisions

Modules to build / modify (confirmed):

- **TaskRegister** (`nornir.core.plugins`, new): map `(name, platform, connection, colour)` → implementation; explicit `register()` + entry-point `auto_register()`. Colour derived via `is_async_task`. Follows the `ConnectionPluginRegister` precedent of *one* registry serving both colours rather than two parallel registries — same reasoning as `nornir/core/plugins/connections.py`.
- **Task contract types** (`nornir.core.tasks`, new): the Protocol + `input_model`/`output_model` convention a task is defined by. One contract, two implementation Protocols (sync and async siblings) for the same reason `ConnectionPlugin` / `AsyncConnectionPlugin` are siblings: `typing.Protocol` cannot express an optional member, so a single Protocol carrying both `run` and `arun` would break every single-colour implementation under mypy.
- **`run_task` / `arun_task` dispatcher** (`nornir.core.Nornir`, new): the deep module — per-host resolve connection + implementation + colour, validate I/O, execute via the existing runner. The two entry points share one `_prepare_task_run` / `_finalize_task_run` pair and differ only in the colour of the generated per-host task and in `run` vs `await arun`, mirroring how `run`/`arun` share `_prepare_run`/`_finalize_run` today.
- **Connection resolution** (helper within the dispatcher, new): precedence run-arg → `preferred_connection` → graceful fail. Colour-blind — it resolves a connection *name*; whether that name is opened sync or async is the implementation's business (FR-016).
- **`preferred_connection`** (`nornir.core.inventory` + `SimpleInventory`, extends): new inherited host attribute with serialization support.
- **Preflight policy `on_missing`** (dispatcher, new — P2): all-or-nothing coverage check before execution, keyed on the required colour.

Other decisions:

- **API / interface surface**: new `Nornir.run_task(name, *, connection=None, params, on_missing="skip")` and `async Nornir.arun_task(...)` with an identical signature; new `preferred_connection` inventory field; new `TaskRegister` public registry. Purely additive — no existing signature, protocol member, default or entry-point name changes. Semver: MINOR.
- **Colour is explicit at the call site, not inferred.** Rejected: a single `run_task` that inspects the registry and picks whichever colour is available. It would make the same line of user code drive a loop or not depending on what happens to be installed, which is precisely the failure mode the async feature's colour guards exist to eliminate.
- **No implicit colour bridge in v1.** Rejected: wrapping a sync implementation in `asyncio.to_thread` for async callers, or driving an async implementation from `run_task` via `asyncio.run`. The first hides per-host thread cost behind a call that looks non-blocking and reintroduces the thread-per-host model `AsyncRunner` exists to avoid; the second nests or duplicates loop ownership, which `RunnerInEventLoopError` forbids. See D4.
- **Error handling**: reuse `PluginAlreadyRegistered` / `PluginNotRegistered` semantics for the registry. Two distinct new conditions surfaced as failed `Result`s (default) or a run-level abort (P2): "no implementation for `(platform, connection)`" and "no *`<colour>`* implementation for `(platform, connection)`". The colour-mismatch error belongs to the `NornirAsyncError` family established by the async feature, so `except NornirAsyncError` catches every colour problem in one place. Input/output validation surfaces Pydantic `ValidationError`.
- **Data / persistence**: no datastore; inventory schema gains `preferred_connection`.
- **Dispatch key**: `(platform, connection, colour)`. OS version and model are explicitly out of scope for v1.
- **Return value**: `AggregatedResult` envelope with a validated Pydantic model as the `Result.result` payload (see Open Questions D1).

## Testing Decisions

- **What makes a good test here.** Test observable behaviour — dispatch selects the correct implementation *and colour*, validation rejects/accepts the right inputs, resolution honours the precedence order, uncovered hosts fail the agreed way — not the registry's internal storage.
- **Unit tests** (agreed): `TaskRegister` (registration, colour derivation, same-key-different-colour is not a conflict, same-key-same-colour is, entry-point loading, lookup miss); dispatcher (per-host resolution, input/output validation, graceful vs. abort); colour mismatch produces the *specific* message (SC-005); `arun_task` on a sync runner raises `RunnerNotAsyncError` before dispatch; connection resolution precedence; `preferred_connection` group/defaults inheritance.
- **Integration / contract tests**: an end-to-end run over a mixed-platform inventory with fake implementations for two or more `(platform, connection)` pairs, asserting typed payloads and a graceful failure for an uncovered host. Run the **same** contract and inventory twice — once through `run_task` with `ThreadedRunner`, once through `arun_task` with `AsyncRunner` — and assert the results are equivalent (SC-002).
- **Async-specific tests**: `pytest-asyncio` in strict mode, per the constitution. Assert the loop stays responsive during `arun_task` (SC-008), that no per-host thread is created (SC-009), that a sync-only host under `arun_task` fails per-host without leaking a coroutine, and that `ConnectionLoopMismatchError` from a reused inventory across two `asyncio.run` calls lands as that host's failure and not as a dispatcher crash.
- **E2E scenario**: define `get_config`, register `ios/napalm` and `eos/napalm` implementations in both colours plus one platform in sync only, run across a mixed fleet on both entry points, assert each `Result.result` is the output model, that the uncovered host reports "no implementation", and that the sync-only host under `arun_task` reports the colour-mismatch message.
- **Prior art**: existing plugin-registration tests for `PluginRegister`; existing inventory inheritance tests for group/defaults resolution; `tests/core/test_async.py` and `tests/plugins/processors/test_async_runner.py` for the async harness shape; `tests/plugins/connections/test_echo.py` for a two-colour plugin under test.

## Governance Gates Crossed

- [ ] Database schema or migration change
- [x] **API / public interface change** — new `run_task` and `arun_task` methods on the core `Nornir` object; new `preferred_connection` inventory field and serialization schema; new `TaskRegister` registry and two new implementation Protocols. Additive only; MINOR release.
- [ ] New dependency — Pydantic is already used in the inventory model; no new runtime dependency expected. (Confirm during planning.)
- [ ] CI/CD workflow change
- [ ] Authentication / authorization change
- [x] **Project principle** — departure from Nornir's "batteries-excluded" stance: the registry and contract types live in core (concrete vendor implementations still ship in companion packages). Requires explicit maintainer sign-off.
- [x] **Plugin contract change (Constitution VI)** — two new Protocols third parties implement structurally. Getting the sync/async split wrong here breaks every conforming implementation at once with no inheritance error to catch it, which is why the sibling-Protocol shape is settled up front rather than during implementation.

## Assumptions

- Vendor/driver implementations continue to live in companion packages (e.g. `nornir_napalm`, `nornir_scrapli`); core ships the registry and contract, not the implementations.
- `(platform, connection, colour)` is a sufficient dispatch key for v1; finer resolution (version/model) can layer on later without changing the key.
- Pydantic is acceptable as the contract mechanism, consistent with its existing use in the inventory model.
- The existing runner/processor/result model is expressive enough to host `run_task`/`arun_task` without changes to the execution core — the async feature already proved this for `arun`.
- During the migration period most companion packages will ship one colour, not both. The library's usefulness therefore depends more on the *quality of the colour-mismatch failure* than on any dispatch feature. Hence SC-005.
- **Known ceiling**: output-model validation is CPU work executed on the caller's loop thread on the async path. For large payloads (a full running config parsed into a deep model) this measurably delays other coroutines. v1 accepts it; the upgrade path is `asyncio.to_thread` around validation, or leaving large payloads as `str` fields in the output model. Task authors should keep output models cheap to validate. Not solved in v1 because the fix is a one-line change once a real workload shows it matters, and guessing now buys a thread hop nobody asked for.

## Out of Scope (v1)

- A bundled standard task catalog (v1 defines the mechanism, not a library of concrete tasks in core).
- Dispatch refinement by OS version or device model.
- Any implicit sync↔async adapter (see D4).
- Discovery/introspection tooling (listing available tasks and their coverage per colour). Wanted, and made more valuable by the two-colour split — still not v1.
- Any change to the existing `nr.run()` / `nr.arun()` API or the `Task`/`Result` classes beyond payload typing.
- Async-aware processors — deferred by the async feature itself (FR-014 there) and not revisited here.

## Open Questions

- **D1** — Return type: `AggregatedResult` with a typed payload (leaning), or a bespoke generic `TaskRunResult` container?
- **D2** — Method names: `run_task`/`arun_task` (leaning — it is the naming pattern `run`/`arun` already set) vs. something less easily confused with the existing `run`.
- **D3** — Contract identity: input/output models attached to the Protocol, or declared in a separate registration manifest?
- **D4** — Colour adapters: never (v1 position), or offer an *explicit, opt-in* `allow_thread_bridge=True` on `arun_task` that runs sync implementations via `asyncio.to_thread`? An explicit flag would materially ease the migration period described in Assumptions, at the cost of a second execution model in the dispatcher. Deliberately deferred, not refused.
- **D5** — Preflight reporting shape: one exception listing uncovered hosts (as the pre-async PRD had it), or a structured coverage report the caller inspects before deciding? The colour split doubles the number of ways a host can be uncovered, which strengthens the case for the structured form.

## Further Notes

- Related specs: `specs/001-async-core-support` — this PRD assumes it as delivered.
- Related ADRs: `docs/adr/0001-async-support.md` — the sibling-Protocol pattern, the colour rule, and the "internal tasks adapt, user tasks are constrained" rule all come from there and are reused verbatim.
- Source of this PRD: the pre-async Task Library PRD (same document, earlier tab), re-derived against the async surface as merged — `nornir/core/__init__.py` (`run`/`arun`, `close_connections` colour dispatch), `nornir/core/task.py` (`is_async_task`, `start`/`astart` guards), `nornir/core/plugins/connections.py` (the sibling-Protocol precedent), `nornir/core/inventory.py` (`aget_connection`, loop binding), and `specs/001-async-core-support/contracts/public-api.md`.
