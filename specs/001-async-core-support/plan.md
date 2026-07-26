# Implementation Plan: Async Support in the Nornir Core

**Branch**: `dga/feat-async-gdz3w` | **Date**: 2026-07-25 | **Spec**: [spec.md](spec.md)

**Input**: Feature specification from `/specs/001-async-core-support/spec.md`

## Summary

Add async support to Nornir additively, in three shipping phases plus one deferred, exploiting the
fact that `Nornir.run` already contains **zero** concurrency logic — it delegates entirely to
`self.runner.run(...)` (`nornir/core/__init__.py:142`).

- **Phase 1** — `AsyncRunner` (asyncio + `Semaphore(num_workers)`, default 20) and a coroutine-aware
  `Task` (`astart`/`arun`). `AsyncRunner.run()` owns a loop via `asyncio.run`, so **`nr.run()` drives
  async tasks with no change to `Nornir` at all**. This is the whole of Phase 1's blast radius:
  `Task` plus one new plugin.
- **Phase 2** — a sibling `AsyncConnectionPlugin` protocol (`aopen`/`aclose`), `Host.a*` connection
  accessors reusing the existing inventory-resolution code verbatim, and `AsyncEcho`, a stdlib-only
  reference plugin over `asyncio.open_connection`.
- **Phase 3** — `Nornir.arun` for callers already inside a loop, built by extracting `run`'s
  non-concurrent orchestration into two private helpers so `run` and `arun` cannot drift.
- **Phase 4** — async processor hooks. Deferred; no user story depends on it.

**Delivery order is 1 → 3 → 2 → 4**, which is deliberately not the phase numbering. Phase 3 depends
only on Phase 1, delivers the highest-priority story (US2), and runs under a single caller-owned loop —
so it is the entrypoint that can hold connections safely across calls. Shipping it before Phase 2 means
the async connection lifecycle lands on the entrypoint without the loop-lifetime constraint (D11).

Two design calls diverge from the PRD's literal wording and are flagged for maintainer review:
the async connection members go in a **sibling protocol** rather than as "optional members" of
`ConnectionPlugin` (which `typing.Protocol` cannot express without breaking every existing sync
plugin — research.md D7), and the reference async connection plugin is **stdlib-only** rather than
asyncssh/httpx-backed (both would be new runtime dependencies — research.md D8).

The dual-lens critique ([critiques/critique-20260725-190737.md](critiques/critique-20260725-190737.md))
found two real defects in the first draft of this plan, both fixed here: `close_connections` dispatches
a **sync** task through the runner, which the colour check would reject under `AsyncRunner`, breaking
`with nornir_object:` for every async user (D12); and async connections cached across `nr.run()` calls
bind to a loop that `asyncio.run` has already closed (D11).

## Technical Context

**Language/Version**: Python 3.10+ (`requires-python = ">=3.10"`; classifiers 3.10 → 3.14)

**Primary Dependencies**: stdlib `asyncio` only at runtime. Runtime dependencies remain exactly
`ruamel.yaml>=0.17` — **no new runtime dependency** (FR-007, research.md D1). **One new development
dependency**: `pytest-asyncio`, unpinned in the `dev` group, per the maintainer clarification of
2026-07-25 (spec.md → Clarifications; research.md D9 revised). `uv.lock` therefore *does* change, in
PR #1 only. `asyncio.TaskGroup` is deliberately unavailable to us: it is 3.11+ and the matrix
includes 3.10.

**Storage**: N/A — "Data / persistence: none". No new data structures; `Result`, `MultiResult`,
`AggregatedResult`, `Inventory`, `Config` are reused unchanged (FR-005).

**Testing**: pytest via `make pytest`, with **`pytest-asyncio` in `asyncio_mode = "strict"`** — every
async test carries an explicit `@pytest.mark.asyncio` (research.md D9, revised). The suite deliberately
mixes styles: async tests for anything awaiting `arun`/`astart`, plain sync tests for everything reached
through the loop-owning `nr.run()`, because a plugin-managed test always has a running loop and so cannot
assert the no-loop case FR-010 depends on. nbval executes the docs notebooks — **unaffected**, since
notebook cells keep using `asyncio.run(...)` for the copy-pasteability reason in D10. Coverage via
`coverage run --source=nornir`.

**Target Platform**: Linux, macOS, Windows — all first-class (Constitution IV). The reference plugin
uses TCP loopback only, avoiding the subprocess/signal APIs where Windows' Proactor loop actually
differs.

**Project Type**: Python library with an entry-point plugin ecosystem.

**Performance Goals**: no per-host OS thread (SC-006); at most `num_workers` host executions in
flight (SC-005); a coroutine on the caller's loop keeps being scheduled during `arun` (SC-003). No
throughput target is set — the PRD's "thousands of hosts" is an overhead claim, not a latency SLO.

**Constraints**: additive-only public API → MINOR release (FR-011); stdlib only (FR-007);
`num_workers` default 20 (FR-008); every new error path actionable without reading source (SC-008).

**Scale/Scope**: ~6 source files touched, ~2 new source files, ~4 new test files, 1 new notebook.
Public surface grows by 1 runner, 2 protocols, 9 methods, 6 exceptions, 2 entry points.

## Constitution Check

*GATE: Must pass before Phase 0 research. Re-check after Phase 1 design.*

### Initial evaluation (pre-research)

| Principle | Verdict | Notes |
|-----------|---------|-------|
| I. Python-First, No DSL | ✅ PASS | `async def` functions called from Python. No DSL, no YAML control flow. `pdb`/`breakpoint()` still steps into user task code — `astart` awaits the user function directly with nothing between. |
| II. Thin Core, Capability at the Edge | ⚠️ REVIEW | Two new in-tree plugins (`AsyncRunner`, `AsyncEcho`), which Principle II says needs maintainer approval. No new runtime dependency. See Complexity Tracking. |
| III. Typed and Statically Verified | ✅ PASS | Full annotations; no new `type: ignore`/`noqa`. `ASYNC` ruff rules already enabled and will police core's own async code. |
| IV. Tested Across the Support Matrix | ✅ PASS | asyncio is stdlib on all platforms; TCP loopback only. No POSIX assumptions. |
| V. Executable, Current Documentation | ✅ PASS | New nbval-executed howto notebook, plugin-authoring page, config parameters, `CHANGELOG.rst`. |
| VI. Stable Public API, Semantic Versioning | ⚠️ REVIEW | Fully additive → MINOR. But FR-004's literal mechanism would break every third-party sync plugin; resolved by the sibling protocol. One behavioural change on the sync path (`Task.start` awaitable guard). See Complexity Tracking. |

**Gate result**: PASS with two items to justify. Proceeded to Phase 0.

### Post-design re-evaluation (after Phase 1)

| Principle | Verdict | Evidence from the design |
|-----------|---------|--------------------------|
| I | ✅ PASS | No new indirection between `nr.run()` and the user's function beyond the existing `Task.start` equivalent. |
| II | ⚠️ JUSTIFIED | Concurrency stays entirely behind the runner seam — `AsyncRunner` adds no concurrency code to core. `ruamel.yaml` remains the only **runtime** dependency; asyncssh/httpx were **rejected** specifically to hold this line (research.md D8). One development dependency (`pytest-asyncio`) is added by maintainer direction — a test-toolchain change, not a change to what users install. Both new in-tree plugins are mandated by FR-006. |
| III | ✅ PASS | Every new signature in contracts/public-api.md is fully annotated. The `_start_*` refactor removes duplication rather than adding suppressions. |
| IV | ✅ PASS | No new dependency to break on any platform. Semaphore created per-run, so no loop-binding surprises. Non-blocking test asserts tick advancement, not wall-clock — avoids the flake pattern in the existing `test_blocking_task_multithreading`. |
| V | ✅ PASS | D10 fixes the notebook approach (`asyncio.run` in cells, not top-level await) so nbval output stays genuine. Writing the missing `docs/adr/0001-async-support.md` is now a task. |
| VI | ⚠️ JUSTIFIED | `ConnectionPlugin`, `RunnerPlugin`, `Processor`, `InventoryPlugin` all unchanged. The one sync-path behaviour change affects only input that previously produced garbage plus a `RuntimeWarning`. |

**Gate result**: PASS. Two justified deviations recorded in Complexity Tracking; both need explicit
maintainer sign-off at review, per the Governance section's requirement that deliberate deviations be
recorded in `plan.md`.

## Project Structure

### Documentation (this feature)

```text
specs/001-async-core-support/
├── plan.md              # This file
├── spec.md              # Feature specification
├── research.md          # Phase 0 output — design decisions D1–D10
├── data-model.md        # Phase 1 output — object surface and invariants
├── quickstart.md        # Phase 1 output — 8 runnable validation scenarios
├── contracts/
│   └── public-api.md    # Phase 1 output — additive public API contract
├── checklists/
│   └── requirements.md  # Spec quality checklist
└── tasks.md             # Phase 2 output (/speckit-tasks — NOT created here)
```

### Source Code (repository root)

```text
nornir/
├── core/
│   ├── __init__.py               # MODIFY (Ph1): colour-aware close_connections (D12)
│   │                             # MODIFY (Ph3): arun, aclose_connections,
│   │                             #   _prepare_run/_finalize_run extraction
│   ├── exceptions.py             # MODIFY (Ph1,2,3): 7 new exceptions
│   ├── inventory.py              # MODIFY (Ph2): Host.aget_connection,
│   │                             #   aopen_connection, aclose_connection(s),
│   │                             #   opening-loop record + cross-loop guard (D11)
│   ├── task.py                   # MODIFY (Ph1): astart, arun, _start_* helpers,
│   │                             #   is_async_task, awaitable guard in start
│   └── plugins/
│       ├── connections.py        # MODIFY (Ph2): + AsyncConnectionPlugin protocol
│       └── runners.py            # MODIFY (Ph1): + AsyncRunnerPlugin protocol
└── plugins/
    ├── connections/
    │   └── echo.py               # NEW (Ph2): AsyncEcho reference plugin
    └── runners/
        └── __init__.py           # MODIFY (Ph1): + AsyncRunner

tests/
├── core/
│   ├── test_tasks.py             # MODIFY (Ph1): async subtask cases
│   ├── test_processors.py        # MODIFY (Ph1): hook-ordering assertion for the
│   │                             #   _start_* refactor, both start and astart
│   ├── test_connections.py       # MODIFY (Ph2): async connection cases,
│   │                             #   cross-loop guard
│   ├── test_registered_plugins.py# MODIFY (Ph1,2): async + async_echo registered
│   └── test_async.py             # NEW (Ph3): arun, loop guard, non-blocking,
│                                 #   cancellation
└── plugins/
    ├── connections/
    │   ├── __init__.py           # NEW (Ph2): directory does not exist yet;
    │   │                         #   needed to match tests/plugins/inventory/
    │   └── test_echo.py          # NEW (Ph2): loopback echo integration
    └── processors/
        └── test_async_runner.py  # NEW (Ph1): bounding, gather, colour mismatch,
                                  #   context-manager form, connection cleanup

docs/
├── adr/
│   └── 0001-async-support.md     # NEW (Ph1): the ADR the PRD cites but that
│                                 #   does not exist — written from research.md
├── index.rst                     # MODIFY (Ph1): wire docs/adr/ into the toctree,
│                                 #   else Sphinx reports an orphan and make docs fails
├── howto/
│   ├── async.ipynb               # NEW (Ph1..3): nbval-executed howto. Leads with
│   │                             #   the high-num_workers example (X1)
│   ├── async/config.yaml         # NEW: notebook fixture
│   ├── async/inventory/hosts.yaml# NEW: notebook fixture
│   └── index.rst                 # MODIFY: list the new howto
├── tutorial/overview.rst         # MODIFY (Ph1): cross-reference async so it is
│                                 #   discoverable from where users already are (P5)
├── plugins/index.rst             # MODIFY (Ph2): async plugin authoring contract;
│                                 #   the three arun signatures side by side (E2)
└── configuration/parameters.rst  # MODIFY (Ph1): async runner + num_workers

pyproject.toml                    # MODIFY (Ph1,2): async runner + async_echo
                                  #   connection entry points
CHANGELOG.rst                     # MODIFY (Ph1,2,3): one entry per phase
```

**Structure Decision**: the existing flat library layout is kept exactly — `nornir/core/` for the
framework, `nornir/plugins/<kind>/` for reference plugins, `tests/` mirroring the package, `docs/`
with nbval-executed notebooks. No new top-level directory, and no `src/` migration. The one genuinely
new directory is `docs/adr/`, which already exists as an empty `.gitkeep` placeholder and needs
wiring into the Sphinx tree.

`tests/plugins/processors/test_async_runner.py` looks misfiled but is not: the existing runner tests
already live there (`test_serial.py`, `test_threaded.py`). Following the existing convention beats
being right about the directory name — fixing that misnomer is a separate cleanup, not this feature's
job.

## Pre-merge gates

**A tracking GitHub issue must exist before the first pull request merges.** Constitution **v1.2.0**
(2026-07-26) requires significant core changes to have a tracking issue before the PR merges, and
explicitly states that prototyping on a branch MUST NOT be blocked waiting for one. So this **does not
gate implementation** — build the thing, then make sure the issue is open before asking for a merge.
An earlier revision of this plan treated it as a pre-implementation gate; that was correct under v1.0.0
and is no longer.

Candidate tracker: **#881 "Async Architecture Topics"** — open, opened by maintainer ktbyers, and an
umbrella design issue explicitly listing sync/async interaction, Runner, Tasks, Error Handling, Tests,
and Document. Its sub-issue #880 is scoped to async *inventory*, which this spec puts out of scope, so
the split is consistent with this feature's boundaries. Either confirm #881 as this spec's tracker or
file a dedicated child issue under it.

The issue is also where the two sign-offs in Complexity Tracking must be obtained, both before merge:

1. Approval for two new in-tree plugins, which Principle II caps and gates on maintainer approval.
2. Acceptance of the sibling-protocol deviation from the PRD's "optional members on `ConnectionPlugin`"
   wording.

A third item now belongs here too, from the v1.1.0 dependency amendment: **maintainer approval for the
`pytest-asyncio` dev dependency, recorded in PR #1**. Approval is the gate; no separate dependency PR is
required.

Filing or confirming the issue is an outward-facing action and is left to the maintainer.

## Phase sequencing

Each phase is a separate pull request, each leaves `make tests` green, each is independently shippable.
**Delivery order is 1 → 3 → 2 → 4** — dependencies permit it and two things argue for it.

| Order | Phase | Depends on | Gate before merge |
|-------|-------|-----------|-------------------|
| 1st | 1 — `AsyncRunner` + coroutine-aware `Task` | — | quickstart Scenarios 1, 2, 3, 5a–5c, 6, 9, 10, 12 |
| 2nd | 3 — `Nornir.arun`, `aclose_connections` | Ph1 (`AsyncRunner.arun` is what it awaits) | + Scenarios 4, 5d, 11 |
| 3rd | 2 — async connection protocol + `AsyncEcho` | Ph1 (`astart` must exist to await a connection from a task) | + Scenarios 7, 8 |
| — | 4 — async processor hooks | Ph1 | deferred — not planned for this delivery |

Why 3 before 2:

- **Product**: US2 is a P1 story and the loudest request behind the feature. Sequencing it last means
  the top story is the one that does not ship if delivery stops early.
- **Engineering**: `arun` runs under a single caller-owned loop, which makes the D11 cross-loop
  connection problem structurally impossible on that path. Landing Phase 2 after Phase 3 means the
  async connection lifecycle arrives when there is already a safe entrypoint to hold connections on,
  and D11's guard rails on the `run()` path become a safety net rather than the only defence.

Phase 3 is cheap — `run` and `arun` each become four lines over two shared helpers (D6) — so this
resequencing costs little.

Phase 1 must land the `Task._start_*` refactor **as its own commit, separate from the async
additions**, so that "the existing suite still passes" is verifiable against a pure refactor before
any new behaviour is layered on. This is the single riskiest edit in the feature — `Task.start` is the
hottest path in the codebase. The refactor moves the processor-hook dispatch into helpers, so that
commit must also assert the exact hook call *ordering* is unchanged for both `start` and `astart`;
inverting `task_instance_started` / task-call / `task_instance_completed` is the failure mode the
existing suite is least likely to catch.

## Complexity Tracking

> Deliberate deviations from the constitution, recorded per the Governance section.

| Violation | Why Needed | Simpler Alternative Rejected Because |
|-----------|------------|--------------------------------------|
| **Two new in-tree plugins** (`AsyncRunner`, `AsyncEcho`), beyond the `SimpleInventory`/`SerialRunner`/`ThreadedRunner` set Principle II fixes | FR-006 mandates both: core must ship a reference runner and a reference async connection plugin exercising the end-to-end path. Without in-tree references there is nothing for CI to exercise the async path against and nothing for plugin authors to copy (US5, SC-004). | Shipping them as external packages would leave core's async path untested in core's own CI and give plugin authors no in-repo template. Principle II explicitly permits this with maintainer approval; the spec records the assumption that accepting the PRD grants it. **Needs explicit sign-off.** |
| **`AsyncConnectionPlugin` as a sibling protocol** instead of "optional `aopen`/`aclose` members on `ConnectionPlugin`" as the PRD words it | `typing.Protocol` has no optional members. Adding them to `ConnectionPlugin` makes them required for structural conformance, so every third-party sync plugin (netmiko, napalm, scrapli, …) stops conforming under mypy — violating FR-004's own "without breaking existing sync plugins" and the Principle VI warning that these protocols break "every conforming plugin at once, with no inheritance error to catch it". | A default `NotImplementedError` body does not help: mypy still requires the member on the implementor. `@runtime_checkable` only checks presence, so it restores nothing for type-checking and still needs the `hasattr` probe. The sibling protocol keeps one registry, one config surface, and zero breakage. **Deviates from the PRD's literal wording — needs sign-off.** |
| **`Task.start` gains an awaitable guard** — a behavioural change on the sync path, in a feature whose FR-002 promises the sync path is untouched | Without it, an `async def` task on `ThreadedRunner` "succeeds" with `Result(result=<coroutine object>)` and only a bare `RuntimeWarning: coroutine was never awaited` to show for it. FR-009 requires the mismatch be actionable. | Leaving it silent means the most likely first-time async mistake produces a green run with garbage results. The change affects **only** input that was already broken, so no working sync code is impacted — FR-002 is satisfied in substance. |
| **Reference plugin is stdlib-only** (`asyncio.open_connection`) rather than the asyncssh/httpx skeleton the PRD suggests | Both asyncssh and httpx would be new **runtime** dependencies on core, which Principle II forbids for a single plugin's use case and FR-007 rules out. `asyncio.open_connection` still exercises real non-blocking socket I/O, so the reference remains credible. | A pure in-memory fake would avoid sockets entirely but would never prove async I/O works, making it a poor template (SC-004). A realistic transport reference belongs in an external package — "capability at the edge". |
| ~~**`pytest-asyncio` added as a dev dependency inside PR #1**, rather than in a dedicated dependency PR~~ **No longer a deviation** — resolved by constitution v1.1.0 (2026-07-26) | The constitution's dependency policy was amended to make **maintainer approval** the gate rather than a dedicated issue or dependency-only PR, explicitly so that development is not blocked waiting for one. Carrying `pytest-asyncio` in PR #1 is now the sanctioned path, not an exception to be justified. | Row retained for traceability only. The reviewer obligation survives the amendment and is unchanged: `uv.lock` in PR #1 must contain **only** `pytest-asyncio` and its transitive deps — the amendment relaxed *which PR* carries a dependency, not *how much* it may carry. Approval must still be recorded in the PR. |

## Known gaps carried forward

- **`docs/adr/0001-async-support.md` does not exist.** The PRD cites it as the design of record
  including rejected alternatives; `docs/adr/` holds only `.gitkeep`. research.md reconstructs the
  decisions and writing the ADR is a Phase 1 task, including arguing the three rejected alternatives the
  PRD only names (parallel `AsyncNornir`, async-first facade, `unasync` codegen). If the original
  surfaces, reconcile the two.
- **Phase 4 is unplanned by design.** The non-blocking contract for processor hooks is documented
  (FR-014); async hook variants are not built. The honest reason Phase 4 exists: **every existing
  third-party processor blocks the loop**, because printing results is what processors do. They keep
  working, but one doing slow I/O throttles an async run — documented as a consequence, not just a
  contract.
- **`num_workers=20` will underwhelm the "thousands of hosts" story on first use.** Mitigated by
  documentation leading with the high-concurrency example, by logging the effective cap (FR-017), and by
  SC-009 making equal-concurrency parity falsifiable — not by changing the default (research.md D5).
- **Concurrent `aget_connection` on the same host+connection is unsupported** — a check-then-act race
  across an `await`. Clear error, documented; the per-host-lock fix would put loop-bound state on `Host`,
  which is the D11 bug (research.md D11, open risks).
- **A `BaseException` from one host discards every host's results**, because `gather` cancels siblings.
  Exact parity with `ThreadedRunner`; recorded so it is a known property at review.
- **The reference plugin is the security-weakest and most-copied artifact.** `AsyncEcho` ignores the
  credential parameters and uses plaintext TCP, while being the template SC-004 tells authors to follow.
  Mitigated by a loud docstring and comments marking exactly where a real plugin authenticates — not by
  adding auth to a demo.
- **Trio is not supported.** An anyio-based runner belongs in an external plugin package.
- **The critique's E15 finding ("Zero new dependencies, runtime or development") is superseded** by the
  2026-07-25 clarification. The runtime half still holds absolutely and remains a review red flag; the
  development half no longer does. `uv.lock` changes in PR #1 and only in PR #1.
- **`[tool.pytest]` in `pyproject.toml` is dead configuration** — pytest reads
  `[tool.pytest.ini_options]`, which does not exist yet. Creating it for `asyncio_mode` must not silently
  adopt the stale `filterwarnings` entry, which would start suppressing a warning the suite currently
  shows.

## Open questions for the maintainer

Recorded from the critique; none blocks task generation, all three want an answer before or during the
Phase 1 pull request. They belong on the tracking issue.

1. **Should `AsyncRunner` be in-tree at all?** The only strictly-core change Phase 1 needs is
   `Task.astart`; the runner is exactly what the plugin seam exists for, and Principle II caps in-tree
   plugins. In-tree gives CI coverage of core's own async path and a template for authors; external keeps
   core thinner. If external wins, FR-006 must be amended.
2. **Is `async` the right entry-point name?** Valid in TOML and as a registry string, and it reads best
   in config (`plugin: async`), but it is a Python keyword, so anything deriving an identifier from a
   plugin name breaks on it. `asyncio` or `async_runner` avoid that. This is public API from the first
   release and cannot change without a MAJOR.
3. **Does accepting the PRD constitute the maintainer approval Principle II requires** for two new
   in-tree plugins, or is separate sign-off needed?
