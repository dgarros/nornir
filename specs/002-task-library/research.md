# Phase 0 Research: Task Library

**Feature**: `specs/002-task-library` | **Date**: 2026-07-26 | **Spec**: [spec.md](./spec.md)

Every unknown the spec left to planning, resolved with the alternatives that were rejected and why.
Decisions are referenced as **D1**–**D13** from `plan.md` and `tasks.md`.

---

## D1 — The registry must not reuse `PluginRegister`'s storage

**Decision**: `TaskRegister` is a new class with an **instance-level** dict, not a `PluginRegister`
subclass and not a `PluginRegister[...]` instantiation. It reuses `PluginRegister`'s *shape*
(`register` / `deregister` / `deregister_all` / `get_plugin`-alike / `auto_register`) and its
`PluginAlreadyRegistered` / `PluginNotRegistered` exception semantics, but owns its storage.

**Why this is not a style preference.** `PluginRegister` declares its storage as a class attribute:

```python
class PluginRegister(Generic[T]):
    available: Dict[str, T] = {}
```

Verified at planning time:

```text
ConnectionPluginRegister.available is RunnersPluginRegister.available  →  True
ConnectionPluginRegister.register("probe_marker", object)
"probe_marker" in RunnersPluginRegister.available                      →  True
```

Every register in the process shares **one** namespace. A runner and a connection plugin registered
under the same name collide today. If the task registry were built on the same base, every task name
would enter that shared namespace, and registering a task called `get_config` would conflict with any
plugin — of any kind — that happened to use that name. FR-002 keys on a 4-tuple, so it needs its own
mapping regardless; this finding is why it must not be layered onto the existing one.

**Alternatives rejected**:

- *Subclass `PluginRegister` and set `available = {}` in `__init__`* — works, but relies on shadowing a
  base-class attribute that the base's own `deregister_all` also reassigns. The coupling is invisible at
  the call site and one refactor away from silently sharing again.
- *Fix `PluginRegister` to use instance storage first, then reuse it* — the correct fix, and it belongs in
  its own change. It is a **behavioural** fix to shared public state: any code that today registers
  through one register and reads through another would stop working. That is a separate PR with its own
  test, not a side effect of adding a task library. Recorded in plan.md → Complexity Tracking as
  deliberately out of scope.

**Consequence**: a follow-up issue should be filed for the `PluginRegister` shared-namespace bug. This
feature neither fixes nor inherits it.

---

## D2 — Colour is derived from the callable, never declared

**Decision**: at registration, colour is computed by the existing
`nornir.core.task.is_async_task(fn)`. The registration API accepts no colour argument.

**Why**: FR-003. A declared colour is a second source of truth that can disagree with the function, and
the disagreement surfaces at device-contact time on someone else's fleet. `is_async_task` already
handles plain functions, `functools.partial`, and callable instances with an `async def __call__`, which
is the full set of things `Task` accepts — so there is nothing to re-derive.

**Alternatives rejected**:

- *`register(..., colour="async")`* — lets a typo mis-file an implementation with no error until dispatch.
- *Two registration functions, `register` / `aregister`* — same defect in a different shape, plus twice
  the API for a fact already carried by the object being registered.

---

## D3 — Key encoding: a 4-tuple, not a composite string

**Decision**: `Dict[Tuple[str, str, str, bool], Implementation]` keyed by
`(name, platform, connection, is_async)`.

**Why**: tuple keys are cheap, hashable, exact, and cannot be mis-parsed. A composite string
(`"get_config:ios:napalm:async"`) invites splitting, and platform/connection names are user-supplied — a
platform containing the separator would silently mis-key.

Colour is encoded as a `bool` (`is_async`) rather than a string enum: it is a two-valued fact, `bool` is
what `is_async_task` returns, and an enum would be a third vocabulary for something Python already spells
with `async def`. Messages render it as the words "sync"/"async" at the point of display.

**Rejected**: nested `Dict[str, Dict[str, Dict[str, Dict[bool, Impl]]]]` — four levels of `.get()` with
four "missing" branches, to express one lookup.

---

## D4 — Entry points carry one name, so implementations must self-describe

**Problem**: `importlib.metadata` entry points are `name = target`. A task implementation needs *three*
identifying facts (task name, platform, connection) plus a callable. The existing `auto_register()`
signature — `self.register(entry_point.name, entry_point.load())` — cannot express that.

**Decision**: an implementation is registered as an object that carries its own identity. A decorator
attaches `task_name`, `platform`, and `connection` to the callable; `auto_register()` loads each entry
point target and reads those attributes rather than using the entry-point *name* as the key. The
entry-point name becomes a human label only (used in conflict messages), exactly as a plugin's name is
today.

A target may also be a **list/tuple of implementations**, so one entry point can publish a whole vendor
package's implementations. `auto_register()` registers each in turn.

**Why**: it keeps the three facts adjacent to the function they describe, in the same file, reviewed
together. A vendor author cannot register an implementation under the wrong platform without editing the
line above the function.

**Alternatives rejected**:

- *Encode the triple in the entry-point name* (`get_config.ios.napalm = pkg:impl`) — puts identity in a
  `pyproject.toml` string, far from the code, unvalidated, and un-greppable. Also collides with D3's
  reasoning about separators in user-supplied names.
- *Entry point loads a registration hook that is called with the registry* — maximally flexible and
  therefore unbounded: an import-time hook can do anything, including registering implementations it
  does not own. Declarative data beats an arbitrary callback here.

---

## D5 — Contract mechanism: model-agnostic, no new runtime dependency

**Decision**: core requires of a declared model exactly two capabilities:

1. `Model(**mapping)` raises on invalid data.
2. `isinstance(value, Model)` distinguishes a valid instance.

Nothing else. Core imports no model library. A stdlib `@dataclass` and a Pydantic `BaseModel` both
satisfy this unchanged, so a task author picks; in-tree references and tests use `dataclasses`.

**Why**: the spec's Clarifications record the finding — Pydantic is **not** a Nornir dependency
(`pyproject.toml` declares only `ruamel.yaml>=0.17`; no `pydantic` import exists under `nornir/`). The
source PRD assumed otherwise. Constitution II forbids core taking a runtime dependency to serve one use
case and requires maintainer approval with recorded justification for any new one. Since the two
capabilities above are all core actually *uses*, requiring the library is unnecessary to deliver the
feature.

**What this costs, stated plainly**: Nornir cannot promise a specific validation-error type. A dataclass
raises `TypeError`, Pydantic raises `ValidationError`. FR-007 therefore specifies *when* validation
happens and that the model's own exception propagates unwrapped — not which class it is. Tests assert
timing and propagation, not exception identity.

**Alternatives rejected**:

- *Add Pydantic to core* — crosses the dependency gate the PRD believed was already crossed, for
  capability core does not use. If maintainers prefer this, FR-019 is the requirement to overturn; the
  rest of the design is unaffected, because the two capabilities above are a subset of what Pydantic
  provides.
- *Define a `Validatable` Protocol core checks structurally* — `typing.Protocol` cannot express
  "constructor raises on bad input", so the protocol would document a promise it cannot enforce. Calling
  the constructor *is* the check.
- *Core ships its own mini-validator* — reinventing a solved problem, in core, permanently.

---

## D6 — Output validation is an `isinstance` check, not a re-construction

**Decision**: an implementation returns a model **instance**. Core checks `isinstance(value,
output_model)` and fails the host if not. Core does not accept a mapping and construct the model itself.

**Why**: the implementation author already has the typed data; making them return the instance moves
construction to where the field names are known and lets their editor and mypy check it. Accepting a
mapping would mean core constructs the model, which re-raises D5's question of *which* exception and
would let an implementation return an untyped dict and have core paper over it.

**Rejected**: *accept either an instance or a mapping* — two return contracts for one Protocol, and the
mapping arm makes the Protocol's return annotation a lie.

---

## D7 — Sibling Protocols for the two implementation colours

**Decision**: two Protocols — one for sync implementations, one for async — not one Protocol carrying
both members.

**Why**: this is settled precedent in this codebase, recorded in `nornir/core/plugins/connections.py` and
`docs/adr/0001-async-support.md` (D7 there). `typing.Protocol` has no optional members, so a single
Protocol declaring both a sync and an async member would make every single-colour implementation
non-conforming under mypy. Since D2 expects most vendor packages to ship one colour during the migration,
a combined Protocol would fail for the common case.

The *contract* object remains single and colour-neutral (FR-001) — it is the callable shape that comes in
two, not the task.

---

## D8 — Dispatch failures reach the user as failed Results by raising

**Decision**: the per-host wrapper task **raises** a dedicated exception when resolution fails. It does
not construct a failed `Result` by hand.

**Why**: `Task.start` / `Task.astart` already convert an exception raised by a task function into
`Result(host, exception=e, result=tb, failed=True)`, dispatch the `task_instance_completed` processor
hook, mark the host failed, and feed `AggregatedResult.failed_hosts`. Raising gets FR-011 and FR-014 for
free and guarantees the failure is indistinguishable in shape from any other per-host task failure.
Hand-building a `Result` would duplicate that bookkeeping and drift from it.

**Consequence**: the message quality requirement (FR-011, SC-005) lands entirely in the exception's
`__str__`, which is where the async feature already put its own error-message contract (SC-008 there).

**Rejected**: *return a pre-failed `Result` from the wrapper* — bypasses `_start_exception`, so the
traceback and processor hooks differ from every other failure path for no benefit.

---

## D9 — Two distinct exceptions for the two coverage gaps

**Decision**: `NoImplementationRegistered` (nothing for this `(name, platform, connection)` in any
colour) and `ImplementationColourMismatch` (registered, but only in the other colour). Both derive from a
common `TaskLibraryError`; the colour one **also** derives from the existing `NornirAsyncError`, so
`except NornirAsyncError` catches every colour-related problem in one place, as the async feature
established.

**Why**: FR-011 and SC-005 require the two conditions be distinguishable, and SC-005 requires it be
tested. Two classes make the distinction assertable without string matching. A single exception with a
`reason` field would push tests back to inspecting message text.

`ImplementationColourMismatch`'s message names the colour that *is* available and the corrective action —
switch entry point, or install an implementation of the needed colour — per FR-011.

---

## D10 — The dispatcher builds one colour-correct wrapper, chosen by entry point

**Decision**: the sync entry point builds a `def` wrapper task; the async entry point builds an
`async def` wrapper. Each wrapper resolves the implementation for its own host, calls (or awaits) it, and
validates the output. The wrapper is then handed to the existing runner via the existing
`run` / `arun` path.

**Why**: FR-015. The runner's colour guard (`SyncTaskOnAsyncRunnerError` /`AsyncTaskOnSyncRunnerError`)
must never fire on Nornir-generated work. This is the same rule and the same mechanism
`Nornir.close_connections` already uses — it selects `aclose_connections_task` or
`close_connections_task` on `hasattr(self.runner, "arun")`. The comment on that method warns that any
future internal task must dispatch on colour the same way or reintroduce the bug it fixed. This is that
future internal task.

**Difference from `close_connections`**: colour here is chosen by *which entry point the caller used*
(FR-006), not by sniffing the runner. `run_task` always builds the sync wrapper; if the configured runner
is async, the existing guard correctly rejects it — the caller used the wrong entry point, which is
exactly what FR-006 wants surfaced. `arun_task` checks for an async runner up front and fails with the
existing `RunnerNotAsyncError` (FR-005), mirroring `arun`.

**Rejected**: *one wrapper whose body branches on colour internally* — a single callable cannot be both
colours; `is_async_task` would report one answer and the body would do the other.

---

## D11 — Input arrives as one model instance, checked once before `_prepare_run`

**Decision**: the caller passes `params` as a single already-constructed input-model instance. Both entry
points check `isinstance(params, definition.input_model)`, resolve the task name, and validate `on_missing`
**before** building the `Task` and before `processors.task_started` fires.

**Why one instance rather than `**params` keyword arguments** (added during the design critique): the
invocation methods have keyword parameters of their own — `name`, `connection`, `on_missing`,
`raise_on_error`, `on_good`, `on_failed`. A `**params` form lets those shadow input fields of the same
name, so a contract with a field called `name` — an entirely ordinary field name for a network
operation — could never receive a value. The source PRD specified a single `params` argument; the
`**params` form was a drift, and reverting it removes code rather than adding it.

A pleasant consequence: field-level validation now happens in the *caller's* own code, at the line that
constructs the model, so the traceback points at the offending argument rather than at a Nornir frame.
Nornir's own check reduces to confirming the instance is of the declared type.

**Why once, up front**: FR-007, FR-020 and FR-024 require rejection before any host is dispatched.
Checking inside the per-host wrapper would repeat identical work N times, report a call-level programming
error as N device failures, and — on the async path — do it on the loop thread. Doing it once also means a
bad call never emits a `task_started` hook it will not follow with `task_completed`.

**`on_missing` is validated, not merely compared.** An unrecognised value raises rather than falling
through to the permissive default. This parameter gates change-bearing runs, so `on_missing="fail-run"`
silently behaving as `"skip"` would be the one failure mode in this feature that fails *open*.

**Consequence**: `params` reaching the wrapper is the caller's own instance, passed straight through. The
wrapper does no input work at all.

---

## D12 — `preferred_connection` is a first-class inherited attribute, not a `data` key

**Decision**: add `preferred_connection` to `InventoryElement` (covering `Host` and `Group`) and to
`Defaults`, add it to `Host.__getattribute__`'s inheritable-name tuple, extend `schema()` / `dict()`, and
read it in `SimpleInventory`'s `_get_inventory_element` / `_get_defaults`.

**Not** on `BaseAttributes`: `ConnectionOptions` also inherits from it, and a per-connection
"preferred connection" is meaningless.

**Implementation constraint discovered while reading the code**: `Host.__init__` constructs its default
`Defaults` with **seven positional arguments** —
`Defaults(None, None, None, None, None, None, None)`. A new `Defaults.__init__` parameter must therefore
be appended **after** `connection_options`, or that call silently mis-assigns. This is a concrete
regression trap and is called out in tasks.md.

**Why first-class rather than `host.data["preferred_connection"]`**: the `data` route needs *zero* core
changes — `extended_data()` already inherits through groups then defaults, and `data` is already
serialised — so it is genuinely the lazier option and was seriously considered. It was rejected for two
reasons: `data` is the **user's** namespace, so core reading a magic key out of it collides with any
inventory that already uses that key for its own purposes; and a `data` key cannot be typed, so neither
mypy nor an editor can catch `preferred_connnection`. FR-013 also asks for it in the inventory *schema*,
which `data` does not provide.

**Recorded fallback**: if maintainers object to widening the inventory schema, the `data`-key variant
delivers US4 with no inventory change at all. It is the cheapest thing to fall back to and touches no
other decision here.

---

## D13 — Module placement

**Decision**:

| What | Where | Why |
|------|-------|-----|
| Contract type + the two implementation Protocols | `nornir/core/tasks.py` (new) | Contract types sit beside `nornir/core/task.py`'s execution types without crowding them. Plural name distinguishes "the library of tasks" from "the task being executed". |
| `TaskRegister` + `TaskPluginRegister` instance | `nornir/core/plugins/tasks.py` (new) | Matches `plugins/connections.py`, `plugins/runners.py`, `plugins/inventory.py` — one module per registry, each owning its entry-point path constant. |
| `run_task` / `arun_task` + resolution helpers | `nornir/core/__init__.py` (extend) | They are methods on `Nornir`, and they reuse `_prepare_run` / `_finalize_run` there. |
| New exceptions | `nornir/core/exceptions.py` (extend) | Where `NornirAsyncError` and the connection exceptions already live; D9 needs to inherit from one of them. |
| `preferred_connection` | `nornir/core/inventory.py` + `nornir/plugins/inventory/simple.py` (extend) | D12. |
| Reference contract + fake implementations | `tests/` only | Constitution II: core ships no vendor capability. There is no in-tree *plugin* to add — a test double is not a shipped plugin, so the in-tree plugin limit is not engaged. |

**Rejected**: *a `nornir/tasks/` package* — implies a catalog of concrete tasks in core, which Out of
Scope explicitly forbids for v1. The name would advertise the thing the feature deliberately does not
ship.

---

## Resolved from the spec, no research needed

- **Return type** is `AggregatedResult` (spec Clarifications D1). No container to design.
- **Method names** are `run_task` / `arun_task` (spec Clarifications D2).
- **Models live on the contract** (spec Clarifications D3), so registration carries only the task name.
- **No colour adapter** in v1 (spec Clarifications D4), so no thread-offload path to design.
- **Preflight raises one exception carrying a structured map** (spec Clarifications D5); its shape is
  specified in `data-model.md`.

## Explicitly not investigated

- Async processor hooks — deferred by `specs/001-async-core-support` and out of scope here.
- Dispatch by OS version or device model — out of scope; D3's tuple key extends without restructuring.
- Introspection/discovery tooling — out of scope. Noted only that D3's flat dict makes a later
  "what is registered" query a `dict` scan, so nothing here forecloses it.
