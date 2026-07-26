# Feature Specification: Async Support in the Nornir Core

**Feature Branch**: `dga/feat-async-gdz3w`

**Created**: 2026-07-25

**Status**: Draft

**Input**: PRD "Async support in the Nornir core" — <https://docs.google.com/document/d/1fkGl_ZMHkY1bxWGFcGrsYQds31lVGh0ugxBCAv8yucU/edit>. Light PRD for maintainer review; full design recorded in `docs/adr/0001-async-support.md`.

## Problem

Nornir's concurrency is thread-based. That serves the sync plugin ecosystem well, but it blocks three
things maintainers are increasingly asked for:

1. Nornir cannot be embedded in an async application (FastAPI and friends) without blocking the
   caller's event loop.
2. Async-native transports (scrapli + asyncssh, httpx-based gNMI/RESTCONF, netdev) can only be used
   by wrapping them awkwardly per thread.
3. Thread overhead becomes costly at thousands of hosts.

There is also a widening parity gap: async is the default idiom for I/O-bound Python, and Nornir has
no answer to it.

## Solution Shape

Async support arrives **incrementally and additively**, leaning on the fact that Nornir already
delegates all concurrency to a pluggable runner. Existing sync users see zero change. Capability
lands in phases, each independently valuable:

| Phase | Delivers | Satisfies |
|-------|----------|-----------|
| 1 | An async runner plus a coroutine-aware task object. No public API change. | US1, US3, US4 |
| 2 | An async connection-plugin protocol (`aopen`/`aclose`, `Host.aget_connection`) plus one reference async connection plugin. | US1, US5 |
| 3 | A native `await nr.arun()` entrypoint for callers already inside an event loop. | US2 |
| 4 | Async processor hooks. **Optional / deferred** — see Assumptions. | — |

Phase 1 satisfies US1 for users who drive an async library directly inside their own task (an
`httpx` or `asyncssh` call needs no Nornir connection plugin); Phase 2 adds the same capability
through Nornir's managed connection lifecycle.

**Delivery order is 1 → 3 → 2 → 4**, which is not the same as the phase numbering. Phase 3 depends
only on Phase 1, delivers the highest-priority user story (US2), and — because it runs under a single
caller-owned event loop — is the entrypoint that can safely hold connections across calls. Delivering
it before Phase 2 means the async connection lifecycle lands on top of an entrypoint that does not
have the loop-lifetime constraint described in the Edge Cases below. Phase numbers are kept as the
PRD defines them; only the order in which they ship changes.

## Clarifications

### Session 2026-07-25

- Q: Should async tests use `pytest-asyncio`, or plain `asyncio.run()` in sync test functions? → A: Use `pytest-asyncio`. This reverses the earlier planning decision (research.md D9) that avoided the dependency.
- Q: Which `pytest-asyncio` mode? → A: `strict` — every async test carries an explicit `@pytest.mark.asyncio`.
- Q: Does the new dev dependency land in its own PR, per the constitution's "Dependency updates MUST land in their own dedicated pull request", or inside PR #1 under the "what its own code strictly requires" carve-out? → A: Inside PR #1. **Note (2026-07-26)**: the rule this question was weighing has since been amended. Constitution v1.1.0 makes maintainer approval recorded in the PR the gate and explicitly does not require a dedicated issue or dependency-only PR, so this answer is now simply the sanctioned path rather than a chosen reading.

**Consequence that follows, not a separate choice**: the loop-boundary tests must stay **synchronous**
`def test_*` functions. A `pytest-asyncio`-managed test always runs inside a live event loop, so it
cannot assert the no-loop-running case that the loop-owning `nr.run()` entrypoint depends on (FR-010).
The suite therefore mixes both styles deliberately: `@pytest.mark.asyncio` for anything exercising
`arun` or awaiting directly, plain sync tests for everything reached through `nr.run()`.

## User Scenarios & Testing *(mandatory)*

### User Story 1 - Write async tasks over an async transport (Priority: P1)

An automation engineer writes their task as an `async def` function and drives devices over an
async transport, getting real non-blocking I/O instead of async wrapped in a thread.

**Why this priority**: This is the feature's core value. Without it none of the other stories
matter, and it is the smallest slice that proves the design works end to end.

**Independent Test**: Select the async runner, define an `async def` task that awaits a sleep or an
async transport call, run it against a multi-host inventory, and assert every host produced a
result. Fully testable with Phase 1 alone (an `asyncio.sleep` stand-in for the transport).

**Acceptance Scenarios**:

1. **Given** an inventory of hosts and the async runner selected, **When** the user calls
   `nr.run()` with an `async def` task, **Then** the task executes for every host and an
   `AggregatedResult` is returned.
2. **Given** an `async def` task that awaits an async subtask, **When** the run executes, **Then**
   the subtask result appears in the host's `MultiResult` exactly as a sync subtask would.
3. **Given** an `async def` task that raises, **When** the run executes, **Then** the failure is
   recorded on that host only, other hosts complete, and existing `raise_on_error` behaviour holds.

---

### User Story 2 - Await Nornir from inside an event loop (Priority: P1)

A platform engineer calls Nornir from inside a FastAPI (or any asyncio) handler with `await`, so the
service's event loop is never blocked.

**Why this priority**: This is the embedding story, the loudest request behind the feature, and the
only one Phase 3 satisfies. It is P1 in importance and, per the delivery order above, ships in the
first release alongside Phase 1 — it builds on the async execution path but on nothing else.

**Independent Test**: From inside a running event loop, `await nr.arun(async_task)` and assert both
that results come back and that the loop remained responsive during the run (a concurrent heartbeat
coroutine keeps ticking).

**Acceptance Scenarios**:

1. **Given** code already running inside an event loop, **When** it calls `await nr.arun(task)`,
   **Then** the run completes and returns the same `AggregatedResult` shape as `nr.run()`.
2. **Given** a concurrent coroutine ticking on the same loop, **When** `await nr.arun(...)` is in
   flight, **Then** that coroutine continues to be scheduled — the loop is not blocked.
3. **Given** code already running inside an event loop, **When** it calls the loop-owning
   `nr.run()` instead, **Then** it fails with a clear error naming `arun()` as the fix, and the
   running loop is left untouched.

---

### User Story 3 - Fan out across thousands of hosts with a concurrency cap (Priority: P2)

An operator of a large fleet gets coroutine-based concurrency with a configurable cap, so they can
fan out across thousands of hosts at low per-host overhead without overwhelming devices.

**Why this priority**: A direct Phase 1 by-product and the scale justification for the feature, but
US1 must work before the cap is meaningful.

**Independent Test**: Configure the async runner with a small worker count, run a task across many
more hosts than workers, and assert that the observed peak in-flight count never exceeds the cap
while all hosts still complete.

**Acceptance Scenarios**:

1. **Given** the async runner configured with N workers and M hosts where M > N, **When** the run
   executes, **Then** at most N task executions are in flight at any moment and all M hosts
   produce results.
2. **Given** no explicit worker count, **When** the async runner is constructed, **Then** it
   applies a documented default (see FR-008).
3. **Given** a fleet far larger than the worker count, **When** the run executes, **Then** no
   per-host operating-system thread is created for task execution.

---

### User Story 4 - Adopt async gradually alongside sync (Priority: P2)

A team mid-migration keeps async and sync tasks coexisting — swapping runners per call and sharing
the same result objects — so async can be adopted incrementally rather than in a big bang.

**Why this priority**: This is what makes the feature adoptable by existing users rather than a
fork in the ecosystem. It is largely a constraint on Phases 1–3 rather than new surface.

**Independent Test**: In one script, run a sync task with the threaded runner and an async task with
the async runner off the same inventory, then assert both return `AggregatedResult` objects that can
be processed by the same downstream code.

**Acceptance Scenarios**:

1. **Given** one Nornir object, **When** the user derives one instance with the threaded runner and
   another with the async runner, **Then** both run successfully and return interchangeable result
   objects.
2. **Given** an existing sync codebase, **When** the version containing this feature is installed,
   **Then** no code edits are required and behaviour is unchanged.
3. **Given** a run configured with the async runner, **When** the task passed to it is a plain
   `def` function, **Then** the outcome is well defined and reported clearly rather than silently
   producing an un-awaited coroutine (see FR-009).

---

### User Story 5 - Build an async connection plugin from a reference (Priority: P2)

A plugin author has a documented async `ConnectionPlugin` protocol and a working reference
implementation in core, so they can build async transports against a template instead of guessing.

**Why this priority**: The external transport ecosystem is where async actually pays off; without a
documented contract and a reference, Phase 1's value stays theoretical.

**Independent Test**: Follow the shipped reference to implement a second toy async connection
plugin, register it, and open/use/close it inside an async task — with no core changes needed.

**Acceptance Scenarios**:

1. **Given** an async connection plugin registered under the connections entry point, **When** an
   async task requests the connection for a host, **Then** the connection is opened via its async
   open path and made available to the task.
2. **Given** hosts with open async connections, **When** connections are closed, **Then** each
   plugin's async close path runs and the connection is released.
3. **Given** an existing sync-only connection plugin that implements none of the async members,
   **When** it is registered and used on the sync path, **Then** it keeps working unchanged.

---

### Edge Cases

- **Loop-owning `run()` called from inside a running event loop**: MUST fail fast with a clear,
  actionable error pointing the caller at `arun()`. It MUST NOT monkey-patch, nest, or otherwise
  take over the caller's loop.
- **A blocking (sync) call hidden inside an `async def` task**: stalls the loop and starves other
  hosts. Nornir cannot prevent this; it MUST be documented as the async contract, and the
  documentation MUST name the escape hatch for wrapping blocking calls.
- **Mixed async/sync hosts in a single run**: out of scope as a supported mode. The runner is
  uniform per call; mixing happens across calls (US4), not within one. This MUST be stated in
  documentation.
- **A sync `def` task submitted to the async runner** (or an `async def` task submitted to a sync
  runner): the mismatch MUST surface as a clear error or a documented, deliberate behaviour — never
  a silently dropped coroutine or a "coroutine was never awaited" warning as the only signal.
- **Zero hosts selected**: unchanged from today — a warning, and an empty `AggregatedResult`.
- **Cancellation of an in-flight `arun()`** (the caller's request is cancelled): the run MUST not
  leave orphaned tasks running past cancellation.
- **An async connection outliving the event loop it was opened under.** Connections are cached on the
  host and reused across runs by default. The loop-owning `run()` entrypoint creates and destroys an
  event loop per call, so an async connection opened during one `run()` holds objects bound to a loop
  that is closed before the next `run()` begins. Reusing it MUST NOT fail opaquely or hang: either the
  connection is closed before its loop goes away, or the reuse attempt MUST raise a clear error naming
  `arun()` as the way to hold connections across calls. See FR-015.
- **Nornir's own internal tasks are synchronous.** `close_connections()` — and therefore the
  `with nornir_object:` context-manager form, which calls it on exit — dispatches a sync task through
  the configured runner. With an async runner configured this MUST still work; the colour rule in
  FR-009 applies to user tasks, and MUST NOT make the framework's own housekeeping unusable. See
  FR-016.

## Requirements *(mandatory)*

### Functional Requirements

Requirements FR-001 through FR-006 are carried verbatim in intent from the source PRD. FR-007
onward record decisions that the PRD left open or that follow from its edge cases.

- **FR-001**: The framework MUST execute `async def` task functions with real concurrency bounded by
  a configurable worker count.
- **FR-002**: The existing `nr.run()` signature and behaviour MUST remain unchanged; sync users
  require no migration.
- **FR-003**: Users MUST be able to `await` a Nornir run from within a running event loop (Phase 3).
- **FR-004**: The connection-plugin protocol MUST gain optional async members without breaking
  existing sync plugins.
- **FR-005**: `Result`, `MultiResult`, `AggregatedResult`, `Inventory`, and `Config` MUST be reused
  unchanged across sync and async paths.
- **FR-006**: Core MUST ship a reference async runner and a reference async connection plugin
  exercising the end-to-end path.
- **FR-007**: Async concurrency MUST be built on the Python standard library's async facilities; the
  core MUST NOT take a new **runtime** dependency for this feature. This constrains what Nornir ships to
  users; it does not constrain the test toolchain, so the `pytest-asyncio` **development** dependency
  agreed in Clarifications does not conflict with it.
- **FR-008**: The async runner's default worker count MUST match the existing threaded default of
  20, and MUST be overridable both programmatically and through configuration in the same way the
  threaded runner's is.
- **FR-009**: A colour mismatch between task and runner (sync task on the async runner, or an
  `async def` task reaching a sync runner) MUST produce a clear, actionable error rather than a
  silent no-op or an un-awaited coroutine.
- **FR-010**: Calling the loop-owning `nr.run()` from within a running event loop MUST raise an
  error whose message directs the caller to `arun()`.
- **FR-011**: Async capability MUST be additive to the public API — no existing public signature,
  protocol member, or entry-point contract may change — so the release is a MINOR version under the
  project's semantic-versioning commitment.
- **FR-012**: The async runner MUST be discoverable through the existing runners entry point,
  selectable by name in configuration exactly as `serial` and `threaded` are.
- **FR-013**: Documentation MUST cover: selecting the async runner, writing an `async def` task,
  the non-blocking contract for task and processor code, embedding via `arun()`, and authoring an
  async connection plugin.
- **FR-014**: Processor hooks MUST be documented as required to be non-blocking on the async path.
  Async hook variants are Phase 4 and deferred (see Assumptions). Documentation MUST also state the
  practical consequence: existing processors keep working, and a processor performing slow I/O will
  throttle an async run.
- **FR-015**: An async connection MUST NOT be reachable from an event loop other than the one it was
  opened under. Either the connection is closed before that loop is torn down, or an attempt to reuse
  it across loops MUST raise an error naming `arun()` as the supported way to reuse connections across
  calls. Opaque failure or a hang is not acceptable.
- **FR-016**: The framework's own internal sync tasks — `close_connections()` and the
  context-manager exit that calls it — MUST work unchanged when an async runner is configured. The
  task/runner colour rule in FR-009 constrains user tasks, not Nornir's housekeeping.
- **FR-017**: The async runner MUST record its effective worker count in its logs, so a user
  diagnosing throughput can see the configured cap without reading source.

### Key Entities

- **Runner** (existing plugin contract): gains an async runner sibling. Concurrency stays wholly
  owned by the runner seam — no concurrency logic leaks elsewhere.
- **Task** (existing): becomes coroutine-aware (`astart`/`arun`) so subtasks can be awaited.
- **ConnectionPlugin** (existing protocol): gains optional `aopen`/`aclose` capability. The source PRD
  words this as "gains optional `aopen`/`aclose`" members on `ConnectionPlugin` itself; `typing.Protocol`
  has no optional members, so requiring them there would break every existing sync plugin under mypy and
  violate this requirement's own second clause. The capability is therefore delivered as an opt-in
  **sibling protocol**, leaving `ConnectionPlugin` unchanged. See plan.md → Complexity Tracking; this
  deviates from the PRD's stated mechanism and needs maintainer sign-off.
- **Host** (existing): gains `aget_connection` / `aopen_connection` / `aclose_connection` /
  `aclose_connections`.
- **Nornir** (existing): gains `arun` in Phase 3 — a method on the same object, **not** a new
  parallel class — plus `aclose_connections`, and `close_connections` becomes colour-aware (FR-016).
- **Result / MultiResult / AggregatedResult / Inventory / Config** (existing): unchanged, shared by
  both paths.

## Success Criteria *(mandatory)*

### Measurable Outcomes

- **SC-001**: An existing sync user upgrading sees no behavioural change and needs no code edits —
  the full existing test suite passes unmodified.
- **SC-002**: A user can run an `async def` task against many hosts concurrently and get back result
  objects identical in shape to the sync path.
- **SC-003**: A user can call Nornir from an async web handler without blocking the event loop — a
  concurrent coroutine on the same loop continues to be scheduled throughout the run.
- **SC-004**: A plugin author can implement an async connection plugin by following the shipped
  reference, with no core modifications.
- **SC-005**: With the async runner capped at N workers over M > N hosts, peak observed in-flight
  executions never exceeds N and all M hosts complete.
- **SC-006**: Running a large-fleet async task creates no per-host operating-system thread.
- **SC-007**: All five constitution quality gates (`ruff`, `mypy`, `nbval`, `pytest`, `docs`) pass
  across the supported Python matrix (3.10–3.14) and platforms (Linux, macOS, Windows).
- **SC-008**: Every error path in the Edge Cases section produces a message a user can act on
  without reading Nornir's source.
- **SC-009**: At equal configured concurrency, an async run over N hosts is no worse than the
  threaded run of its sync twin on wall-clock and memory, and does not grow OS threads with N. This is
  what makes the low-per-host-overhead claim falsifiable; at the default worker count of 20 the async
  runner is expected to merely match the threaded runner, and the overhead advantage appears only at
  concurrency levels well above the default.
- **SC-010**: `with nornir_object:` and `close_connections()` behave identically whether a sync or an
  async runner is configured.

### Rollback

The feature is additive and selected by configuration, so rollback is setting `runner.plugin` back to
`threaded`. There is no data migration, no persisted state, and no cleanup step.

## Scope

### In Scope

- Phase 1: async runner plugin plus coroutine-aware task.
- Phase 2: async connection-plugin protocol members, async `Host` connection accessors, and one
  reference async connection plugin.
- Phase 3: `await nr.arun()`.
- Phase 4: async processor hooks — **optional**, deferred (see Assumptions).
- Documentation and tests for all of the above.

### Out of Scope (v1)

- Migrating the external plugin ecosystem (netmiko / napalm / scrapli community packages).
- Async inventory-loading plugins.
- Rewriting the sync core as async-first.

## Assumptions

Decisions taken here that the source PRD left open, and defaults chosen where it was silent:

- **Standard-library asyncio over anyio** (PRD open question 1). The constitution forbids the core
  taking a new runtime dependency to serve a single use case, and asyncio covers everything Phases
  1–3 need. Consequence: the "new dependency" governance gate is **not crossed for runtime
  dependencies** — Nornir still ships with `ruamel.yaml` as its only one. One **development**
  dependency is added, `pytest-asyncio` (see Clarifications), which is a test-toolchain change rather
  than a change to what users install. Trio compatibility is not offered; if it is later wanted, it
  belongs in an external runner plugin.
- **Async tests use `pytest-asyncio` in `strict` mode**, with the dependency landing inside PR #1
  (Clarifications, 2026-07-25). It is declared unpinned (`*`) in the `dev` dependency group, per the
  constitution's rule that development dependencies are unpinned except `ruff`. Loop-boundary tests stay
  synchronous, because a `pytest-asyncio`-managed test always has a running loop and so cannot assert
  the no-loop case FR-010 requires.
- **Default async worker count is 20** (PRD open question 2), matching `ThreadedRunner`. Coroutines
  are cheap, but the cap exists to protect devices, not the client — so consistency and
  predictability win over a higher default. Users who want thousands in flight raise it explicitly.
- **Processor hooks: document the non-blocking contract now; async hook variants stay Phase 4 and
  deferred** (PRD open question 3). No user story depends on Phase 4, so it is listed as optional
  scope and not planned for the v1 delivery.
- **Task colour is explicit**: async tasks are `async def` and use `await task.run(...)`; sync tasks
  are untouched. There is no automatic detection or coercion between the two.
- **The runner remains the sole concurrency boundary.**
- **Real async transports live in external plugin packages**; core ships references only, consistent
  with the "thin core, capability at the edge" principle.
- **The reference async connection plugin is tested against a loopback/echo backend** — no real
  devices in CI.
- **Two governance gates listed in the PRD are treated as not applicable**: "Database schema or
  migration change" and "Authentication / authorization change". The PRD's own implementation notes
  state "Data / persistence: none", and this feature introduces no credential handling beyond what
  existing connection plugins already receive. They appear to be unpruned checklist entries. Gates
  that **do** apply: additive public-API change, and CI/CD workflow change.
- **The in-tree plugin count grows by two** (async runner, reference async connection plugin), which
  the constitution says requires maintainer approval. FR-006 makes both mandatory, so this spec
  assumes that approval is granted as part of accepting the PRD.

## Dependencies

- The existing pluggable runner seam (`RunnerPlugin`), which already owns all concurrency.
- The existing `nornir.plugins.runners` and `nornir.plugins.connections` entry points.
- **`pytest-asyncio`** — a new development dependency (Clarifications, 2026-07-25), unpinned in the `dev`
  group, configured with `asyncio_mode = "strict"`. **Corrected 2026-07-26 during T004**: the earlier
  claim that the existing `[tool.pytest]` table is dead configuration is **false** for the pytest this
  repo pins. pytest 9 reads `[tool.pytest]` as native TOML, reports `configfile: pyproject.toml`, and
  **errors out** if `[tool.pytest.ini_options]` is also present ("Cannot use both … simultaneously").
  `asyncio_mode = "strict"` therefore goes into the existing `[tool.pytest]` table; no
  `[tool.pytest.ini_options]` table is created, and the `filterwarnings` entry is left exactly as it is —
  it is live, not stale, so there is nothing to move and nothing to suppress that was not already
  suppressed.
- `docs/adr/0001-async-support.md` for the full design and the rejected alternatives (a parallel
  `AsyncNornir` class, an async-first facade, `unasync` codegen). **Note**: this ADR is referenced
  by the PRD but is not yet present in the repository.
- **A tracking GitHub issue — required before the first pull request merges, not before implementation.**
  Constitution v1.2.0 (2026-07-26) requires significant core changes to have a tracking issue before the
  PR merges, and explicitly does not block prototyping on a branch. Candidate: **#881 "Async Architecture
  Topics"** (open, ktbyers) — a maintainer-opened umbrella design issue covering sync/async interaction,
  Runner, Tasks, Error Handling, Tests, and Document; its sub-issue #880 covers async *inventory*, which
  this spec puts out of scope. Either confirm #881 as this spec's tracker or file a dedicated child issue,
  and record the number here. It is also where the maintainer sign-offs belong: two new in-tree plugins
  (Constitution II), the sibling-protocol deviation from the PRD's wording, and approval for the
  `pytest-asyncio` development dependency.

## Notes on concurrency semantics

Async execution runs on a single-threaded event loop, which *removes* the data races the threaded
runner tolerates today on shared inventory state (`Host` data mutation, `data.failed_hosts`). No
locking is introduced because none is needed. The one place async is *more* exposed than threads is a
check-then-act sequence across an `await`: two coroutines opening the same connection on the same host
concurrently is deterministic in async where the GIL made it merely unlikely in threads. Concurrent
`aget_connection` for the same host and connection name is therefore not supported and must fail
clearly.
