# Implementation Plan: Task Library

**Branch**: `dga/feat-task-library-xaxb8` | **Date**: 2026-07-26 | **Spec**: [spec.md](./spec.md)

**Input**: Feature specification from `specs/002-task-library/spec.md`

## Summary

Give Nornir a **task library**: one named contract per logical operation, many vendor implementations
registered against it, and per-host dispatch that picks the right one by
`(platform, connection, colour)`. Two entry points — `nr.run_task(...)` and `await nr.arun_task(...)` —
mirror the existing `run`/`arun` pair, so the same contract serves sync callers and callers already
inside an event loop with no colour branching in user code.

The technical approach is deliberately parasitic on machinery that already exists. Dispatch resolves an
implementation and builds **one colour-correct wrapper task per run**, then hands it to the existing
runner through the existing `_prepare_run` / `_finalize_run` seam — so processors, `AggregatedResult`,
`failed_hosts` and `raise_on_error()` all come for free and the execution core is untouched. Resolution
failures are **raised** inside the wrapper, because `Task.start`/`Task.astart` already turn a raised
exception into a failed `Result` with the right hooks and bookkeeping. The registry mirrors
`PluginRegister`'s shape and its `PluginAlreadyRegistered` semantics but owns its own storage (research
D1 — the existing base shares one dict process-wide).

The one place the plan departs from the source PRD: the contract is **model-agnostic** and core takes no
new runtime dependency. The PRD assumed Pydantic was already a core dependency; it is not. Core needs only
"constructing the model rejects bad data" and "`isinstance` identifies a valid instance", which a stdlib
dataclass provides, so requiring Pydantic would cross a governance gate to buy capability core does not
use (research D5).

## Technical Context

**Language/Version**: Python 3.10–3.14 (the repository's declared support matrix)

**Primary Dependencies**: none added. Core keeps `ruamel.yaml>=0.17` as its only runtime dependency
(FR-019). No new development dependency either — `pytest-asyncio` is already present from
`specs/001-async-core-support`.

**Storage**: N/A. The registry is an in-process dict; nothing is persisted.

**Testing**: `pytest`, with `pytest-asyncio` in `strict` mode for the async path (every async test carries
an explicit `@pytest.mark.asyncio`). Fake in-repo implementations only — no real devices, consistent with
how the async reference connection plugin is tested.

**Test isolation is mandatory, not optional.** `TaskPluginRegister` is a module-level singleton and
`auto_register()` runs at `InitNornir` time, so registrations leak between tests and into the *existing*
suite unless every test that touches the registry is wrapped in a fixture calling
`TaskPluginRegister.deregister_all()`. A session-level test asserts the registry starts empty, so leakage
fails loudly rather than producing a confusing pass.

**Target Platform**: Linux, macOS, Windows — all first-class per Constitution IV.

**Project Type**: Library (single package, `nornir/`).

**Performance Goals**: No throughput target of its own; the feature adds no concurrency. Two constraints
inherited from the async path: awaiting a library task must not block the caller's loop (SC-008) and must
create no per-host OS thread (SC-009). Both are properties of the runner it delegates to, so they are
verified rather than engineered.

**Constraints**:

- Purely additive public API — no existing signature, protocol member, default, or entry-point name
  changes. MINOR release (FR-021, Constitution VI).
- No new runtime dependency (FR-019, Constitution II).
- `mypy` at the repository's configured strictness, with no new entries in the `pyproject.toml`
  suppression lists (Constitution III).
- Output validation runs on the caller's loop thread on the async path — an accepted ceiling, documented,
  not solved in v1 (spec Assumptions).

**Scale/Scope**: Two new modules, four existing modules extended, one new entry-point group, four new
exceptions. Registry lookup is O(1) per host. Expected diff: roughly 400–500 lines of implementation plus
tests and docs.

## Constitution Check

*GATE: evaluated before Phase 0 research, and again after Phase 1 design.*

Evaluated against Nornir Constitution v1.2.0.

| Principle | Verdict | Evidence |
|-----------|---------|----------|
| **I. Python-First, No DSL** | ✅ Pass | A contract is a Python object; an implementation is a Python function; registration is a decorator or a call. Nothing is described in YAML and no control flow leaves Python. The one inventory addition (`preferred_connection`) is inventory *data*, which the principle explicitly permits. `pdb` steps straight from the wrapper into the vendor implementation — one frame, no interpreter layer. |
| **II. Thin Core, Capability at the Edge** | ⚠️ **Needs sign-off** | The principle names the core's three jobs as inventory modelling, task dispatch and concurrency, and the plugin registry. A task registry and per-host dispatch land squarely inside "task dispatch" and "the plugin registry", so the mechanism belongs. What is genuinely new is that core now defines a *vocabulary* vendors implement against — a step toward "batteries included" even though no vendor code ships. No new in-tree plugin is added and no runtime dependency is taken. Recorded in Complexity Tracking; the spec lists this as a maintainer sign-off. |
| **III. Typed and Statically Verified** | ✅ Pass | All new code fully annotated; `make mypy` and `make ruff` are gates in tasks.md. No new suppression-list entries. The contract is generic over its input/output model types so a call site keeps its types — which is the point of the feature. |
| **IV. Tested Across the Whole Support Matrix** | ✅ Pass | Unit + integration + async tests, all pure-Python with no OS or path assumptions, so the matrix is satisfied by construction. `make pytest` on 3.10–3.14 × 3 platforms is a gate. |
| **V. Executable, Current Documentation** | ✅ Pass | A how-to notebook (`make nbval`-verified, genuine output), a plugins-page section on authoring implementations, and a `CHANGELOG.rst` entry are tasks, not follow-ups. |
| **VI. Stable Public API, Semantic Versioning** | ✅ Pass | Additive only — new methods, new registry, new Protocols, one new optional inventory field. No existing Protocol gains a member, so no third-party plugin stops conforming. MINOR. The two *new* Protocols become public contract on release and are designed as siblings (research D7) precisely so that a single-colour implementation conforms. |
| **Quality gates** | ✅ Pass | `make tests` (ruff, mypy, nbval, pytest, docs) is the final gate in tasks.md. |
| **Dependency policy** | ✅ Pass — gate not crossed | No runtime or development dependency added (FR-019, research D5). This *corrects* the source PRD, which believed Pydantic was already present. |
| **Development Workflow** | ⚠️ Pre-merge gate | A tracking GitHub issue is required before the first PR **merges** (v1.2.0), not before implementation. It carries both sign-offs below. |

**Post-Phase-1 re-check**: no verdict changed. The design added no dependency, no in-tree plugin, and no
change to an existing Protocol. The Principle II tension is unchanged from the pre-research reading — it
is inherent to the feature, not a consequence of a design choice made during planning, so no alternative
design would retire it.

## Project Structure

### Documentation (this feature)

```text
specs/002-task-library/
├── prd.md               # Source PRD (async-aligned)
├── spec.md              # Feature specification
├── research.md          # Phase 0 output — D1..D13
├── data-model.md        # Phase 1 output — entities, keys, exception shapes
├── quickstart.md        # Phase 1 output — end-to-end walkthrough
├── contracts/
│   └── public-api.md    # Phase 1 output — the additive public surface
├── checklists/
│   └── requirements.md  # Spec quality checklist
├── alignment-check.md   # PRD ↔ spec alignment report
└── tasks.md             # Phase 2 output (/speckit-tasks)
```

### Source Code (repository root)

```text
nornir/
├── core/
│   ├── __init__.py            # EXTEND — run_task, arun_task, resolution + preflight helpers
│   ├── exceptions.py          # EXTEND — TaskLibraryError and its three subclasses
│   ├── inventory.py           # EXTEND — preferred_connection on InventoryElement + Defaults
│   ├── task.py                # UNCHANGED — is_async_task and Task.start/astart reused as-is
│   ├── tasks.py               # NEW — TaskDefinition + the two implementation Protocols
│   └── plugins/
│       └── tasks.py           # NEW — TaskRegister + TaskPluginRegister instance
├── init_nornir.py             # EXTEND — one line: TaskPluginRegister.auto_register()
└── plugins/
    └── inventory/
        └── simple.py          # EXTEND — read/write preferred_connection

tests/
├── core/
│   ├── test_task_library.py        # NEW — registry, resolution, validation, both entry points
│   ├── test_task_library_async.py  # NEW — async dispatch, colour mismatch, loop responsiveness
│   └── test_inventory.py           # EXTEND — preferred_connection inheritance + round-trip
└── inventory_data/                 # EXTEND — preferred_connection fixtures

docs/
├── howto/
│   └── task-library.ipynb     # NEW — nbval-verified walkthrough
├── plugins/index.rst          # EXTEND — authoring an implementation, both colours
└── api/                       # EXTEND — generated API pages for the two new modules

pyproject.toml                 # EXTEND — the nornir.tasks entry-point group declaration
CHANGELOG.rst                  # EXTEND — feature entry
```

**Structure Decision**: the existing single-package library layout is kept as-is. Two new modules are
added at the locations research D13 justifies: `nornir/core/tasks.py` for contract types (beside
`core/task.py`'s execution types) and `nornir/core/plugins/tasks.py` for the registry (matching the
one-module-per-registry pattern of `plugins/connections.py`, `plugins/runners.py`,
`plugins/inventory.py`). No `nornir/tasks/` package is created — that name would advertise a catalog of
concrete tasks in core, which Out of Scope forbids.

## Implementation Phases

Phase numbering matches the spec's Solution Shape. Delivery order is 1 → 2 → 3 → 4.

### Phase 1 — Contract, registry, sync dispatch (US1)

Contract types and the two implementation Protocols; `TaskRegister` with derived colour, conflict
semantics, and entry-point auto-registration; `run_task` with an explicit run-level connection;
input validation before dispatch; output validation per host; graceful per-host miss via a raised
exception. Delivers a complete, useful feature on its own for sync users.

### Phase 2 — Async dispatch and colour diagnosis (US2)

`arun_task` mirroring `arun`, including the up-front async-runner check; colour-aware resolution; the
two distinct coverage-gap exceptions and their messages. This is where SC-005 is earned.

### Phase 3 — Preflight (US3)

`on_missing="fail_run"` on both entry points: a coverage pass over the selected hosts before any task is
built, raising with a structured per-host map. Reuses Phase 1/2 resolution — no second resolution path.

### Phase 4 — `preferred_connection` (US4)

The inherited, serialisable inventory attribute, completing the connection precedence chain. Last because
every earlier phase works with an explicit run-level connection.

## Key Design Decisions

Full reasoning and rejected alternatives in [research.md](./research.md); this is the index.

| # | Decision |
|---|----------|
| D1 | `TaskRegister` owns instance-level storage — `PluginRegister.available` is a class attribute shared by every register in the process (verified). |
| D2 | Colour derived via `is_async_task` at registration; no colour argument exists. |
| D3 | Key is the tuple `(name, platform, connection, is_async)`. |
| D4 | Implementations self-describe their `(task_name, platform, connection)`; the entry-point name is a label only. |
| D5 | Model-agnostic contract; no new runtime dependency. |
| D6 | Output validated by `isinstance`; implementations return instances, not mappings. |
| D7 | Sibling Protocols per colour — `typing.Protocol` has no optional members. |
| D8 | Resolution failures **raise**; `Task.start`/`astart` convert them to failed Results. |
| D9 | Two exceptions for the two gap kinds; the colour one also derives from `NornirAsyncError`. |
| D10 | One colour-correct wrapper per run, chosen by entry point — not by sniffing the runner. |
| D11 | Input validated once, before `_prepare_run` and before `task_started`. |
| D12 | `preferred_connection` is a first-class inherited attribute; the `data`-key variant is the recorded fallback. |
| D13 | Module placement as in the source tree above. |

## Risks

| Risk | Mitigation |
|------|------------|
| The `Defaults(None × 7)` positional call in `Host.__init__` silently mis-assigns if a new parameter is inserted before `connection_options`. | Append the new parameter last. Called out as its own task with a test that constructs a bare `Host` and asserts `preferred_connection is None` while the other seven are unchanged (research D12). |
| A future contributor adds another internal core task without colour dispatch, reintroducing the bug `close_connections` fixed. | The existing warning comment on `close_connections` already states the rule. The wrapper builders follow it, and the async test asserts the guard never fires on Nornir-generated work (FR-015). |
| `TaskRegister` accidentally rebased onto `PluginRegister` later, silently entering the shared namespace. | A test asserts a task name and a plugin name may coincide without conflict — it fails if storage is ever shared (research D1). |
| Model-agnostic validation reads as "validation is optional". | FR-007/FR-010 are behavioural, and tests assert timing and propagation rather than exception class. Documentation states the two capabilities a model must have. |
| Reviewers may reject the Pydantic decision. | Confined to FR-019 and D5. Overturning it changes a dependency declaration and the reference model's base class; no other decision depends on it. |
| Registry registrations leak between tests, or into the existing suite via `InitNornir`'s `auto_register()`. | A `deregister_all()` fixture is required around every registry-touching test, plus a session-level assertion that the registry starts empty (Technical Context above). |
| `auto_register()` is never wired up, so an installed implementation package is silently invisible and FR-022/SC-007 are quietly false. | `nornir/init_nornir.py` is in the touched-files tree above and has its own task, covered by a test that reaches an entry-point-registered implementation through `InitNornir` with no explicit registration. |
| Preflight and the run resolve independently and drift, so preflight reports coverage the run does not honour. | One shared `_resolve` function (research D10), plus a test that a host passing preflight never then fails with a coverage error during the run. |

## Complexity Tracking

> Deviations requiring justification, per Constitution Governance.

| Violation | Why Needed | Simpler Alternative Rejected Because |
|-----------|------------|--------------------------------------|
| **Principle II** — core defines a task vocabulary that vendors implement against, edging past "batteries excluded". | The feature's entire value is a *shared* contract; a contract that lives in one vendor package is not shared, and one per vendor is the status quo the PRD exists to fix. Core ships the mechanism only — no vendor code, no new in-tree plugin, no runtime dependency. | Shipping the registry as an external package (`nornir_tasks`) was considered. Rejected: dispatch needs `Nornir.run_task`, per-host connection resolution, and inventory inheritance — all core-private seams. An external package would either fork them or drive core through public APIs it would have to widen anyway, which is a bigger core change than this one. |
| **Deviation from the PRD's stated mechanism** — the PRD names Pydantic as the contract mechanism and asserts it is already a dependency. | The assertion is false (verified: `ruamel.yaml` is the only runtime dependency; no `pydantic` import under `nornir/`). Taking the dependency would cross Constitution II's gate for capability core does not use. | Adding Pydantic to core was considered and is a one-line change if maintainers prefer it. Rejected as the default because model-agnostic delivers the same user-visible behaviour — including full Pydantic support for authors who want it — at zero dependency cost. |
| **`PluginRegister`'s shared-namespace bug is left unfixed.** | Fixing it changes behaviour of shared public state: code registering through one register and reading through another would break. That belongs in its own PR with its own test and its own semver judgement. | Fixing it inside this feature was rejected: it would mix an unrelated behavioural fix into an additive feature, and this feature does not need the fix — it needs only not to inherit the bug, which D1 achieves. A follow-up issue should be filed. |

## Post-Design Constitution Re-check

Re-evaluated after `data-model.md`, `contracts/public-api.md` and `quickstart.md` were written:

- **No new dependency** appears anywhere in the design. ✅
- **No existing Protocol, signature, default, or entry-point name changes.** The two new Protocols are
  new surface; `RunnerPlugin`, `ConnectionPlugin`, `Processor`, `InventoryPlugin` and `TransformFunction`
  are untouched. ✅ MINOR confirmed.
- **No new in-tree plugin.** The new entry-point group is a registry seam; the only implementations in the
  repository are test doubles. ✅
- **Typing** is stricter than the status quo, not looser: the contract is generic over its model types, so
  a `run_task` call site keeps the output type. ✅
- **Documentation** is planned as executable (nbval notebook), not prose-only. ✅
- The **Principle II** tension and the **PRD deviation** remain the only two items needing maintainer
  sign-off, both recorded above and in the spec's Dependencies. Neither is resolvable by a different
  design; both are properties of building the feature at all.
