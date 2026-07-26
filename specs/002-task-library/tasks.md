---
description: "Task list for the Task Library feature"
---

# Tasks: Task Library

**Input**: Design documents from `specs/002-task-library/`

**Prerequisites**: [plan.md](./plan.md), [spec.md](./spec.md), [research.md](./research.md),
[data-model.md](./data-model.md), [contracts/public-api.md](./contracts/public-api.md),
[quickstart.md](./quickstart.md), [critiques/critique-20260726-124643.md](./critiques/critique-20260726-124643.md)

**Tests**: **Mandatory, not optional.** Constitution IV requires every behavioural change to arrive with
tests. Test tasks below are therefore first-class, not decoration.

## Format: `[ID] [P?] [Story] Description`

- **[P]**: can run in parallel — different files, no dependency on another incomplete task
- **[Story]**: which user story the task serves (US1–US4), or `—` for shared/infrastructure work
- Exact file paths are given in every task

## Path Conventions

Single-package library layout, per plan.md → Project Structure: `nornir/` for source, `tests/` for tests,
`docs/` for documentation.

---

## Phase 1: Setup (shared infrastructure)

**Purpose**: the registry seam and the test isolation everything else depends on.

- [X] **T001** [—] Add the `nornir.tasks` entry-point group to `pyproject.toml` under
  `[project.entry-points]`. Declares the group only — core registers no implementations of its own
  (Constitution II). *Ref: FR-022, contracts §2.*
- [X] **T002** [—] Add `TaskPluginRegister.auto_register()` to `nornir/init_nornir.py`, alongside the four
  existing `auto_register()` calls. **Without this, FR-022 and SC-007 are false** — an installed
  implementation package would never be discovered. One added line; no signature change.
  *Ref: critique E11, contracts §2.*
- [X] **T003** [P] [—] Add a `pytest` fixture in `tests/conftest.py` that calls
  `TaskPluginRegister.deregister_all()` before and after any test touching the registry, plus a
  session-scoped test asserting the registry starts empty. The registry is a module-level singleton and
  `auto_register()` runs at `InitNornir` time, so without this, registrations leak between tests **and into
  the existing suite**. *Ref: critique E8, plan → Technical Context.*

**Checkpoint**: `make pytest` still green; no behaviour added yet.

---

## Phase 2: Foundational (blocking — no user story can proceed without this)

**Purpose**: contract types, protocols, exceptions, and the registry. Nothing here is user-visible on its
own, and everything after it depends on all of it.

- [X] **T004** [—] Create `nornir/core/tasks.py` with `TaskDefinition(Generic[InputT, OutputT])` —
  `name`, `input_model`, `output_model` as read-only properties. Generic on purpose: it is what lets a
  `run_task` call site keep its output type. Reject an empty `name` at construction.
  *Ref: FR-001, data-model §1.*
- [X] **T005** [—] In the same module add the sibling protocols `TaskImplementation` and
  `AsyncTaskImplementation`, with identical parameter lists in the same order. **Two protocols, not one
  with both members** — `typing.Protocol` has no optional members, so a combined protocol would make every
  single-colour implementation non-conforming under mypy. Carry a module docstring explaining this, mirroring
  `nornir/core/plugins/connections.py`. *Ref: FR-001, research D7, contracts §1.*
- [X] **T006** [—] In the same module add the `implements(task, *, platform, connection)` decorator,
  attaching `nornir_task_name` / `nornir_platform` / `nornir_connection` and returning the function
  **unchanged** so it stays directly callable and testable. Accept either a `str` or a `TaskDefinition` as
  `task`. **No colour argument** — colour is derived at registration. *Ref: FR-003, data-model §2.*
- [X] **T007** [—] Add to `nornir/core/exceptions.py`: `TaskLibraryError`, `NoImplementationRegistered`,
  `NoConnectionForHost`, `TaskOutputValidationError`, `TaskCoverageError` (with an `uncovered` attribute),
  and `ImplementationColourMismatch` inheriting from **both** `TaskLibraryError` and the existing
  `NornirAsyncError` so `except NornirAsyncError` catches every colour problem in one place. Add the
  frozen `CoverageGap` dataclass. *Ref: FR-011, FR-018, research D9, data-model §6.*
- [X] **T008** [—] Create `nornir/core/plugins/tasks.py` with `TASKS_PLUGIN_PATH = "nornir.tasks"` and
  `TaskRegister`, using **instance-level** storage (`self._available`, `self._definitions`).
  **Do not subclass or instantiate `PluginRegister`**: its `available` is a class attribute shared by every
  register in the process — verified, `ConnectionPluginRegister.available is RunnersPluginRegister.available`
  is `True` — so task names would collide with plugin names. Implement `register_task`, `get_task`,
  `register`, `deregister`, `deregister_all`, `get_implementation`, `has_any_colour`. Derive colour with
  `is_async_task`. Reuse `PluginAlreadyRegistered` / `PluginNotRegistered` semantics. Expose the
  `TaskPluginRegister` singleton. *Ref: FR-002, FR-003, FR-020, research D1–D3, contracts §2.*
- [X] **T009** [—] Implement `TaskRegister.auto_register()`: load each `nornir.tasks` entry point, accept a
  single implementation **or a list/tuple** of them, read each one's self-describing attributes, and raise
  `ValueError` naming the missing attribute and `@implements` if any is absent. The entry-point *name* is a
  label used in conflict messages only. *Ref: FR-022, research D4.*
- [X] **T010** [P] [—] Tests for the registry in `tests/core/test_task_library.py`: registration and
  lookup; colour derived correctly for `def`, `async def`, `functools.partial`, and a callable instance with
  `async def __call__`; same key + different object → `PluginAlreadyRegistered`; same key + identical object
  → accepted; **same `(name, platform, connection)` in two colours → both registered, not a conflict**;
  unknown task name → `PluginNotRegistered`; missing self-describing attribute → `ValueError`.
- [X] **T011** [P] [—] Test that **a task name and a plugin name may coincide** — register a task called
  `threaded` and assert the `threaded` runner still resolves. This test fails if `TaskRegister` is ever
  rebased onto `PluginRegister`, which is exactly the regression it exists to catch. *Ref: research D1,
  plan → Risks.*
- [X] **T012** [P] [—] Test `auto_register()` end to end: an implementation published through the
  `nornir.tasks` entry point is reachable after `InitNornir` with **no explicit registration**. Go through
  `auto_register()` rather than `register()`, following the pattern in
  `tests/plugins/connections/test_echo.py`. *Ref: FR-022, SC-007, critique E11.*

**Checkpoint**: registry and contract types complete and tested. `make mypy` and `make ruff` green.

---

## Phase 3: User Story 1 — One typed task across a mixed fleet (P1) 🎯 MVP

**Goal**: `nr.run_task(...)` dispatches per host on the sync path, validates both ends, and fails uncovered
hosts gracefully.

**Independent test**: register sync implementations for `ios` and `eos`, run over an inventory that also has
a `junos` host, assert typed payloads for the first two and an actionable failed `Result` for the third.

- [X] **T013** [US1] Add `_resolve_connection(host, connection)` to `nornir/core/__init__.py`: run-level
  argument → the host's `preferred_connection` → raise `NoConnectionForHost`.
  **Correction (verified during implementation)**: `Host` has no `preferred_connection` attribute until
  T033–T035 land, so a direct read raises `AttributeError` rather than yielding `None`. Use
  `getattr(host, "preferred_connection", None)` with a comment pointing at Phase 6; T035 then replaces it
  with a direct typed read. *Ref: FR-009, data-model §4.*
- [X] **T014** [US1] Add `_resolve_implementation(host, name, connection, is_async)`: exact registry lookup;
  on a miss, `has_any_colour` decides between `ImplementationColourMismatch` and
  `NoImplementationRegistered`. **One function, three callers** — the sync wrapper, the async wrapper, and
  preflight — so coverage checking can never disagree with dispatch. Log the resolved
  `(task, host, platform, connection, colour, implementation)` at `debug`. A host whose resolved `platform`
  is `None` takes the not-registered branch with a message naming the missing platform, not a phantom
  `None`. *Ref: FR-008, FR-011, FR-025, research D10, critique E4/E10.*
- [X] **T015** [US1] Compose the `NoImplementationRegistered` message so it **lists the
  `(platform, connection, colour)` triples registered for that task name**, alongside the host, task,
  platform and connection. This is what answers "what *is* available?" without the introspection API that
  Out of Scope defers. Add a `TaskRegister.registered_for(name)` accessor returning those triples —
  T008's member list omitted it, so this task must supply it rather than reach into `_available`.
  *Ref: FR-011, critique P2, data-model §6.*
- [X] **T016** [US1] Add `_validate_output(definition, value, host)` raising `TaskOutputValidationError`
  when `isinstance` fails. The message names the **expected model and the received type — never the received
  value**, so a validation failure cannot leak device configuration into logs.
  *Ref: FR-010, critique E6, research D6.*
- [X] **T017** [US1] Add the module-level sync wrapper task `_library_task(task, *, definition, connection,
  params)`: resolve, call, validate output, return. A plain module-level `def` so `Task.copy()` works, `pdb`
  steps into the implementation from one frame up, and the traceback names real user code (Constitution I).
  Let resolution exceptions **propagate** — `Task.start` converts them to failed Results with the right
  hooks and bookkeeping. *Ref: FR-015, research D8, D10, data-model §5.*
- [X] **T018** [US1] Add `Nornir.run_task(task, params, *, connection=None, on_missing="skip",
  raise_on_error=None, on_good=True, on_failed=False, name=None)` to `nornir/core/__init__.py`. In order:
  resolve the definition (accepting a `str` or a `TaskDefinition`), validate `on_missing` (T029 supplies the
  validator), `isinstance`-check `params` against `definition.input_model` raising `TypeError` on mismatch,
  then build the sync wrapper and go through the existing `_prepare_run` → `runner.run` → `_finalize_run`
  path. **`params` is one instance, never `**kwargs`** — the method's own keywords would otherwise shadow
  input fields of the same name. *Ref: FR-004, FR-007, FR-014, critique E1, research D11.*
- [X] **T019** [P] [US1] Tests in `tests/core/test_task_library.py`: mixed-platform run produces
  `output_model` instances per host; the uncovered host produces a failed `Result` whose message names its
  platform, connection **and the registered triples**; other hosts still complete; `params` of the wrong
  type is rejected **before any implementation runs** (assert with a call-counting fake); an implementation
  returning the wrong type fails only its own host; the returned `AggregatedResult` preserves `failed`,
  `failed_hosts` and `raise_on_error()`. *Ref: US1 acceptance 1–5, SC-003, SC-004.*
- [X] **T020** [P] [US1] Test that a contract with an input field named `name` — and one named
  `connection` — works. This is the collision the critique caught; the test is what stops `**kwargs` being
  reintroduced. *Ref: critique E1.*

**Checkpoint**: US1 is independently shippable. A sync user gets the whole value proposition here.

---

## Phase 4: User Story 2 — The same contract, awaited from an event loop (P1)

**Goal**: `await nr.arun_task(...)` with colour-aware resolution, and a colour mismatch that diagnoses
itself.

**Independent test**: with `AsyncRunner`, run over a fleet where one platform has an async implementation
and another only a sync one; assert typed payloads for the first and `ImplementationColourMismatch` for the
second.

- [X] **T021** [US2] Add the module-level async wrapper `_alibrary_task(...)`: identical to T017 but
  `async def` and awaiting the implementation. Two wrappers rather than one branching body, because a single
  callable cannot be both colours — `is_async_task` would report one answer and the body would do the other.
  *Ref: FR-015, research D10.*
- [X] **T022** [US2] Add `Nornir.arun_task(...)` with a signature **identical** to `run_task`'s. Check
  `hasattr(self.runner, "arun")` up front and raise the existing `RunnerNotAsyncError` before anything is
  dispatched, mirroring `arun`. Then the same ordered checks as T018, the async wrapper, and
  `await runner.arun(...)` through `_prepare_run` / `_finalize_run`. *Ref: FR-005, FR-006, FR-014.*
- [X] **T023** [US2] Compose `ImplementationColourMismatch`'s message: host, task, platform, connection, the
  colour that **is** available, the colour needed, and **both** corrective actions (use the other entry
  point, or install an implementation of the needed colour). *Ref: FR-011, SC-005, data-model §6.*
- [X] **T024** [P] [US2] Async tests in `tests/core/test_task_library_async.py` (`@pytest.mark.asyncio`,
  strict mode): async dispatch returns the same result shape and typed payloads as the sync path; a
  sync-only host under `arun_task` raises `ImplementationColourMismatch` **asserted by class, not by message
  text** (SC-005), fails only that host, and leaves **no unawaited coroutine** (assert no
  `RuntimeWarning`); `arun_task` on a sync-only runner raises `RunnerNotAsyncError` before any host runs.
- [X] **T025** [P] [US2] Test loop responsiveness (SC-008): a heartbeat coroutine on the caller's loop keeps
  ticking while `await nr.arun_task(...)` is in flight. And no per-host OS thread is created (SC-009).
  Follow the harness already in `tests/core/test_async.py`.
- [X] **T026** [P] [US2] Test the equivalence claim (SC-002): **one** contract and **one** inventory run
  through `run_task` with `ThreadedRunner` and `arun_task` with `AsyncRunner` produce equivalent results,
  with no colour branching in the test's own calling code.
- [X] **T027** [P] [US2] Test connection-error passthrough (FR-017): an async implementation whose
  connection name is already open as a **sync** connection surfaces `ConnectionNotAsync` as that host's
  failed `Result` with its own message intact; likewise `ConnectionLoopMismatchError` for an async
  connection reused under a second `asyncio.run`. The dispatcher must not rewrite or swallow either.
- [X] **T028** [P] [US2] Test that Nornir-generated wrappers never trip the runner's colour guard (FR-015):
  neither `SyncTaskOnAsyncRunnerError` nor `AsyncTaskOnSyncRunnerError` fires on a correct
  entry-point/runner pairing. Conversely, `run_task` under `AsyncRunner` **should** raise
  `SyncTaskOnAsyncRunnerError` — the caller used the wrong entry point, and FR-006 wants that surfaced.

**Checkpoint**: both P1 stories complete. The feature is fully usable on both paths.

---

## Phase 5: User Story 3 — Abort a change-bearing run up front (P2)

**Goal**: opt-in preflight that contacts no device and explains every gap.

**Independent test**: run with preflight over a fleet with one uncovered host; assert the raise, the
per-host reasons, and that no device was contacted.

- [X] **T051** [US3] **Added during implementation (chunk 4 finding).** `run_task` under `AsyncRunner`
  correctly raises `SyncTaskOnAsyncRunnerError` per FR-006, but the message is un-followable: it names
  Nornir's *private* wrapper and instructs the user to "Define `_library_task` with `async def`". A
  `run_task` caller must instead be told to `await nr.arun_task(...)`. Catch it at the `run_task` boundary
  and re-raise with a message naming the caller's actual corrective action, leaving the plain `nr.run()`
  path's message untouched. SC-012 requires every error path be actionable without reading Nornir's
  source, and this one is not. Add a test asserting the message names `arun_task` and does **not** name
  `_library_task`.
- [X] **T052** [US3] **Added during implementation (chunk 4 finding).** Consolidate the pre-dispatch checks
  now duplicated between `run_task` and `arun_task` (definition resolution, `on_missing` validation,
  `params` type check, and the `fail_run` gate) into one shared private helper, so the two entry points
  cannot drift. Chunk 4 deliberately left the duplication rather than refactor a just-landed method.
- [X] **T029** [US3] Add `_validate_on_missing(value)` raising `ValueError` naming the accepted values
  (`"skip"`, `"fail_run"`). **Must not fall through to the permissive default**: this parameter gates
  change-bearing runs, so a typo that silently disabled the gate is the one failure mode in this feature
  that fails *open*. Called first in both entry points (already wired by T018/T022).
  *Ref: FR-024, critique E3.*
- [X] **T030** [US3] Add `_preflight(hosts, name, connection, is_async)`: walk the selected hosts calling
  the **same** `_resolve_*` helpers as dispatch, catching instead of propagating, and building
  `Dict[str, CoverageGap]` with `kind` in `not_registered` / `wrong_colour` / `no_connection` and
  `available_colour` set only for `wrong_colour`. Raise `TaskCoverageError` carrying the map if non-empty.
  Runs **after** input validation and **before** `_prepare_run`, so nothing is dispatched and no
  `task_started` hook fires. *Ref: FR-012, FR-018, data-model §6.*
- [X] **T031** [P] [US3] Tests: one uncovered host under `fail_run` raises and **no device is contacted**
  (assert with a connection-opening spy); `e.uncovered` names every uncovered host with the right `kind`;
  full coverage proceeds identically to `skip`; `skip` does not abort; a misspelled `on_missing` such as
  `"fail-run"` raises `ValueError` **rather than running the change unguarded**.
  *Ref: US3 acceptance 1–5, SC-006.*
- [X] **T032** [P] [US3] Test that preflight and dispatch cannot disagree: a host that passes preflight
  never subsequently fails with a coverage error during the run. Guards the shared-resolution invariant.
  *Ref: critique E4.*

**Checkpoint**: change-gating available on both entry points.

---

## Phase 6: User Story 4 — Each host brings its own transport (P3)

**Goal**: `preferred_connection` as an inherited, serialisable inventory attribute, completing the
precedence chain.

**Independent test**: hosts with differing `preferred_connection` — direct, group-inherited,
defaults-inherited — each run their own connection's implementation.

- [X] **T033** [US4] Add `preferred_connection: Optional[str] = None` to `InventoryElement`
  (`__slots__`, `__init__`, `schema()`, `dict()`) in `nornir/core/inventory.py`, covering both `Host` and
  `Group`. **Not on `BaseAttributes`** — `ConnectionOptions` inherits from it, where a preferred connection
  is meaningless. *Ref: FR-013, data-model §7.*
- [X] **T034** [US4] Add the same to `Defaults`, **appending the parameter after `connection_options`**.
  `Host.__init__` constructs its fallback `Defaults` with **seven positional arguments** —
  `Defaults(None, None, None, None, None, None, None)` — so inserting anywhere earlier silently
  mis-assigns them. *Ref: research D12, plan → Risks.*
- [X] **T035** [US4] Add `"preferred_connection"` to the inheritable-name tuple in
  `Host.__getattribute__`. Inheritance host → groups → defaults then comes free from the existing
  machinery — no new resolution code. Then simplify T013's `getattr(host, "preferred_connection", None)`
  to a direct typed read, now that the attribute exists, and drop its Phase 6 comment. *Ref: FR-013.*
- [X] **T036** [US4] Read `preferred_connection` in `_get_inventory_element` and `_get_defaults` in
  `nornir/plugins/inventory/simple.py`. Existing inventory files stay valid unchanged.
- [X] **T037** [P] [US4] Test the positional-argument trap directly: construct a bare `Host`, assert
  `preferred_connection is None` **and** that `hostname`, `port`, `username`, `password`, `platform`,
  `data` and `connection_options` on its defaults are unshifted. This is the test that catches T034 being
  done wrong. *Ref: research D12.*
- [X] **T038** [P] [US4] Tests in `tests/core/test_inventory.py`: inheritance from host, group and
  defaults; `dict()` / `schema()` round-trip; a `SimpleInventory` YAML fixture in `tests/inventory_data/`
  carrying the attribute at all three levels; an inventory without it behaves exactly as before.
- [X] **T039** [P] [US4] Tests for the full precedence chain: each host runs its own resolved connection's
  implementation; a run-level `connection=` overrides every host's preference; a host with none anywhere
  fails with `NoConnectionForHost`. *Ref: US4 acceptance 1–5, FR-009.*

**Checkpoint**: all four user stories complete.

---

## Phase 7: Documentation, polish, and gates

- [X] **T040** [P] [—] Write `docs/howto/task-library.ipynb` from `quickstart.md`, with **genuine executed
  output** (never hand-written — Constitution V). Cover: defining a contract, both colours of
  implementation, both entry points, reading each of the two coverage-gap messages, the precedence chain,
  **migrating from a hand-written `if host.platform ==` block**, and the loop-thread validation ceiling on
  the async path. Add the fixture config/inventory it needs under `docs/howto/task-library/`.
  **Also document the preflight-on-a-reused-Nornir subtlety found in chunk 5**: under `on_missing="skip"`,
  failed hosts land in `data.failed_hosts`, which shrinks a later run's host selection — so calling
  preflight a second time on the same `Nornir` object walks fewer hosts and the gate is correspondingly
  weaker. Correct behaviour (preflight walks exactly what would run), but surprising enough to need saying.
  *Ref: FR-023, critique P5/E7.*
- [X] **T041** [P] [—] Register the notebook in `docs/index.rst`, and add sanitizer entries to
  `docs/nbval_sanitize.cfg` if any output is non-deterministic.
- [X] **T042** [P] [—] Extend `docs/plugins/index.rst`: authoring an implementation in each colour,
  publishing through the `nornir.tasks` entry point, the two capabilities a model must provide, and that
  **`TypedDict` is unsupported** (no runtime class, fails `isinstance`).
- [X] **T043** [P] [—] Document in the same place that **registration is setup-time only** — reads during a
  run are safe, mutating the registry mid-run is unsupported, as for every existing Nornir register — and
  that installing an implementation package carries the **same trust model as installing a connection
  plugin**. *Ref: critique E5/E9.*
- [X] **T044** [P] [—] Add generated API pages for `nornir.core.tasks` and `nornir.core.plugins.tasks`
  (`docs/build_api.sh` conventions).
- [X] **T045** [P] [—] Add the `CHANGELOG.rst` entry. Additive feature, MINOR release.
- [X] **T046** [—] Verify every message required by `data-model.md` §6 names both the offending object and
  the corrective action (SC-012), and that `TaskOutputValidationError` names the received **type** and never
  the received value.
  **Verified**: all five exceptions name the host and a corrective action; `TaskOutputValidationError`
  renders the received *type* (`'dict'`), never the value.
- [X] **T047** [—] Run `make tests` — `ruff`, `mypy`, `nbval`, `pytest`, `docs` — and confirm **no new
  entries were added to the `pyproject.toml` suppression lists** (Constitution III) and **no new runtime or
  development dependency appears** (FR-019, SC-010).
  **Verified**: all five gates pass (ruff clean, mypy clean over 53 files, pytest 261, nbval 142, docs built
  with 44 warnings — one *fewer* than before). `pyproject.toml` gained only the empty
  `[project.entry-points."nornir.tasks"]` group: no dependency added, no suppression-list entry added.
  One `# type: ignore[misc]` exists in `tests/core/test_task_library.py`, on a call that is *deliberately*
  ill-typed to prove wrong input is rejected — no real fix exists for it, so Constitution III is satisfied.
- [X] **T048** [—] Confirm the additive-only claim by inspection against
  `contracts/public-api.md` → Compatibility matrix: no existing signature, protocol member, default value,
  or entry-point name changed. Semver verdict MINOR. *Ref: FR-021, SC-011.*
  **Verified**: `core/task.py`, `plugins/register.py`, `plugins/runners.py`, `plugins/connections.py`,
  `processor.py` and `plugins/runners/__init__.py` are untouched. No existing `Nornir` method signature
  changed. One deviation from the original matrix, already recorded there:
  `SyncTaskOnAsyncRunnerError.__init__` gained a keyword-only `library_task` parameter (additive;
  positional args and the existing message unchanged). Semver verdict **MINOR** stands.

---

## Pre-merge gate (not a blocker on implementation)

- [ ] **T049** [—] Open or identify the tracking GitHub issue. Constitution v1.2.0 requires it before the
  **pull request merges**, explicitly not before code is written, so this does not block any task above.
  It must carry **four** items for maintainer decision:
  1. **Principle II sign-off** — core defining a task vocabulary vendors implement against.
  2. **Deviation from the PRD's Pydantic mechanism** — the PRD's premise that Pydantic is already a core
     dependency is false; the design is model-agnostic instead (FR-019, research D5).
  3. **Evidence of user demand** — nothing in the PRD or spec cites an issue, discussion, or in-the-wild
     example of the hand-written dispatch this replaces, and the Principle II argument leans on that
     demand. Record it, or record its absence. *(critique P1)*
  4. **The entry-point group name** — `nornir.tasks` breaks the `nornir.plugins.*` pattern every existing
     group follows, and is frozen once third parties ship against it. *(critique E12)*
- [ ] **T050** [P] [—] File a **separate** follow-up issue for the pre-existing `PluginRegister`
  shared-namespace bug: `available` is a class attribute, so every register in the process shares one
  namespace and a runner and a connection plugin with the same name collide. Out of scope here — fixing it
  changes behaviour of shared public state and needs its own semver judgement — but it should not stay
  undocumented now that it is known. *Ref: research D1, plan → Complexity Tracking.*

---

## Dependencies & Execution Order

```text
Phase 1 (T001–T003)  ─── setup, no dependencies
        │
Phase 2 (T004–T012)  ─── BLOCKING: every story needs the contract types and registry
        │
        ├── Phase 3 (T013–T020)  US1  P1  ← MVP, independently shippable
        │        │
        │        └── Phase 4 (T021–T028)  US2  P1   (reuses T013–T016 helpers)
        │                 │
        │                 └── Phase 5 (T029–T032)  US3  P2   (preflight needs both colours' resolution)
        │
        └── Phase 6 (T033–T039)  US4  P3   ← independent of Phases 4–5; only needs T013
                 │
Phase 7 (T040–T048)  ─── docs and gates, after the code they document
                 │
T049, T050  ─── pre-merge, parallel with everything
```

**Within-phase parallelism**: tasks marked `[P]` touch different files and can run concurrently. Most `[P]`
tasks are tests, which is deliberate — they are written against the interfaces the preceding
non-`[P]` tasks establish.

**Critical path**: T001 → T008 → T014 → T018 → T022 → T030. Everything else hangs off it.

**Phase 6 is genuinely independent** of Phases 4–5: it needs only `_resolve_connection` (T013). If US4 is
deprioritised, `host.preferred_connection` simply stays `None` and the run-level `connection=` argument
carries every earlier story — which is why T013 is written to need no revision when Phase 6 lands.

**Sequencing note within Phase 2**: T009 (entry-point auto-registration) is the last functional task of the
phase on purpose. Explicit `register()` proves the whole design, so a mid-phase stop still leaves something
demonstrable. *(critique P3)*

---

## Requirement Coverage

| Requirement | Tasks |
|-------------|-------|
| FR-001 contract definition | T004, T005 |
| FR-002 registry | T008 |
| FR-003 derived colour | T006, T008, T010 |
| FR-004 sync invocation | T018 |
| FR-005 async invocation | T022, T024 |
| FR-006 colour by entry point | T022, T028 |
| FR-007 input validated once | T018, T019, T020 |
| FR-008 per-host resolution | T014 |
| FR-009 connection precedence | T013, T039 |
| FR-010 output validation | T016, T019 |
| FR-011 actionable per-host failure, two kinds | T015, T023, T019, T024 |
| FR-012 preflight | T030, T031 |
| FR-013 `preferred_connection` | T033–T038 |
| FR-014 `AggregatedResult` preserved | T018, T022, T019 |
| FR-015 colour-correct wrapper | T017, T021, T028 |
| FR-016 transport via host accessors | T017, T021, T027 |
| FR-017 connection errors pass through | T027 |
| FR-018 structured coverage map | T030, T031 |
| FR-019 no new dependency | T047 |
| FR-020 unknown task name | T008, T010 |
| FR-021 additive API | T048 |
| FR-022 entry-point registration | T001, T002, T009, T012 |
| FR-023 documentation | T040, T042 |
| FR-024 `on_missing` validated | T029, T031 |
| FR-025 resolution logged | T014 |
| SC-001 | T040 (by inspection) |
| SC-002 | T026 |
| SC-003 | T019, T031 |
| SC-004 | T019, T024 |
| SC-005 | T023, T024 |
| SC-006 | T019, T031 |
| SC-007 | T012 |
| SC-008 | T025 |
| SC-009 | T025 |
| SC-010 | T047 |
| SC-011 | T047, T048 |
| SC-012 | T046 |

**Total**: 50 tasks — 48 implementation/test/docs plus 2 pre-merge governance items.
