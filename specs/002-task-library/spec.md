# Feature Specification: Task Library

**Feature Branch**: `dga/feat-task-library-xaxb8`

**Created**: 2026-07-26

**Status**: Draft

**Input**: PRD "Task Library (async-aligned)" — `specs/002-task-library/prd.md`. Light PRD for maintainer review, itself derived from the pre-async "PRD: Task Library" tab of <https://docs.google.com/document/d/1c7tESfiJ5D-ngEPNhi6azKhyops2hoSO-hEG4Ie52AA/edit> and re-derived against async support as merged (`specs/001-async-core-support`).

## Problem

A Nornir task is a plain callable (`task(task, **kwargs) -> Result`) with no declared inputs, no declared
outputs, and no awareness of the device it runs against. To perform one logical operation — say "get the
running config" — across a mixed fleet of Cisco IOS, Arista EOS and Juniper Junos, the automation engineer
must hand-write `if host.platform == ...` dispatch or import a different vendor task per platform, and must
discover each task's input/output shape by reading source. This burden is re-solved in every script, and
there is no shared contract that lets vendor implementations be swapped, discovered, or validated against
one another.

Async support widens the gap. The fleet is now heterogeneous along a second axis — **colour**. A task is
either sync (`def`) or async (`async def`), the runner enforces the match, and connections come in two
colours too. A vendor package may ship a sync implementation, an async one, or both. Hand-written dispatch
now has to branch on colour as well as platform, and a caller has no way to know, before running, whether a
given operation can be driven from the async path at all.

**The cost of not building this** is not that users are blocked — hand-written dispatch works. It is that
vendor implementations of the same operation cannot be swapped, compared, or validated against one another,
so the plugin ecosystem has no way to converge on shared operations. This is an interoperability play, not
a capability gap, and that is the frame in which its cost to the core should be judged.

## Solution Shape

A task is defined once as a **contract** — a name, an input model, an output model, and a Protocol — and
anyone registers vendor-specific **implementations** against it. An implementation's colour is *derived*
from the callable at registration (`is_async_task`), never hand-declared, so it cannot disagree with the
function it describes.

The engineer calls `nr.run_task(...)` from sync code or `await nr.arun_task(...)` from inside an event
loop. Nornir resolves, per host, the implementation matching `(platform, resolved_connection,
required_colour)`, runs it through the existing runner and processors, validates the result against the
output model, and returns the usual `AggregatedResult`.

The entry point the caller used determines the required colour. Nornir never sniffs the registry to pick a
colour, never adapts one colour to the other, and never bridges them implicitly. A host with no matching
implementation fails cleanly, and the message says *which* of two distinct things went wrong: nothing is
registered for `(platform, connection)`, or something is registered but only in the other colour.

Capability lands in phases, each independently valuable:

| Phase | Delivers | Satisfies |
|-------|----------|-----------|
| 1 | Contract types, the registry with derived colour, `run_task` with an explicit run-level connection, input/output validation, graceful per-host miss. | US1 |
| 2 | `await nr.arun_task()`, colour-aware resolution, and the colour-mismatch diagnosis. | US2 |
| 3 | Opt-in all-or-nothing preflight (`on_missing="fail_run"`) with a structured coverage report. | US3 |
| 4 | `preferred_connection` as an inherited inventory attribute, completing the connection precedence chain. | US4 |

**Delivery order is 1 → 2 → 3 → 4**, which matches phase numbering but not story priority: Phase 4 serves
the P3 story and ships last, while Phase 3 serves the P2 story. `preferred_connection` is still delivered
in v1 — it is simply the last slice, because everything before it works with an explicit run-level
connection and the PRD names the fully-heterogeneous-fleet journey as the lowest-priority slice to prove.

## Clarifications

### Session 2026-07-26

These resolve the five open questions the source PRD left for maintainer discussion (D1–D5), plus one
factual correction the PRD carried forward from its pre-async predecessor.

- Q: **Return type** — `AggregatedResult` with a typed payload, or a bespoke generic `TaskRunResult`
  container? (D1) → A: `AggregatedResult`, unchanged, with the validated output model as the
  `Result.result` payload. A parallel container would fork the result model that every processor and
  every downstream script already consumes, for no capability gain.
- Q: **Method names** — `run_task`/`arun_task`, or something less confusable with the existing `run`?
  (D2) → A: `run_task` / `arun_task`. The `run`/`arun` pairing is the naming pattern async already
  established; inventing a third vocabulary for the same relationship costs more than the near-miss with
  `run` does.
- Q: **Contract identity** — input/output models attached to the contract, or declared in a separate
  registration manifest? (D3) → A: attached to the contract object. Registration then carries only the
  task name, so a manifest cannot drift from the Protocol it describes.
- Q: **Colour adapters** — never, or an explicit opt-in thread bridge on `arun_task`? (D4) → A: never in
  v1, and not as an opt-in flag either. It is recorded in Out of Scope rather than refused outright, so
  the migration-period argument for it can be re-made with evidence.
- Q: **Preflight reporting shape** — one exception listing uncovered hosts, or a structured coverage
  report the caller inspects? (D5) → A: one exception, carrying the structured per-host coverage map as
  an attribute. This is one API surface that serves both readings; a separate "check coverage" method
  would be a second way to ask the same question.
- Q: **Is Pydantic already available to core, as the PRD assumes?** → A: **No.** `pyproject.toml` declares
  exactly one runtime dependency, `ruamel.yaml>=0.17`, and there is no `pydantic` import anywhere under
  `nornir/`. The PRD's assumption ("Pydantic is already used in the inventory model; no new runtime
  dependency expected") is false — it was inherited from the pre-async PRD and not verified. The
  consequence is material and is resolved in the next entry.
- Q: **Given that, what is the contract mechanism?** → A: **Core is model-agnostic and takes no new
  runtime dependency.** Core requires only two things of a declared model: that constructing it from a
  mapping raises on invalid data, and that `isinstance` distinguishes a valid instance. A stdlib
  `@dataclass` and a Pydantic `BaseModel` both satisfy this with zero adaptation, so task authors who
  want Pydantic use Pydantic, and core neither imports nor requires it. In-tree references and tests use
  `dataclasses`. See FR-019 and Assumptions; this is a deviation from the PRD's stated mechanism and
  needs maintainer sign-off.

**Consequence that follows, not a separate choice**: the *type* of the exception raised by input
validation is the model's, not Nornir's — `TypeError` from a dataclass, `ValidationError` from Pydantic.
The spec therefore cannot require a specific exception class for invalid input (the PRD said "surfaces
Pydantic `ValidationError`"). What it requires instead is that the failure happen before any device is
contacted and that it propagate unwrapped, so the author's chosen model produces the author's chosen
diagnostics. See FR-007 and FR-019.

## User Scenarios & Testing *(mandatory)*

### User Story 1 - One typed task across a mixed fleet (Priority: P1)

An automation engineer defines a task contract once, registers vendor implementations for two platforms,
and runs it across a mixed fleet in a single call — getting typed per-host results back, with uncovered
hosts reported rather than crashing the run.

**Why this priority**: This is the feature's entire value proposition. Nothing else matters if this does
not work, and it is the smallest slice that proves the contract/registry/dispatch design end to end.

**Independent Test**: Define a `get_config` contract, register fake implementations for `ios` and `eos`
against one connection name, run it over an inventory containing those two platforms plus one uncovered
platform, and assert typed payloads for the covered hosts and a failed result with an actionable message
for the third. Fully testable with Phase 1 alone, on the sync path, with no async involvement.

**Acceptance Scenarios**:

1. **Given** an inventory of `ios` and `eos` hosts and a registered `get_config` task with sync
   implementations for both, **When** the engineer calls `nr.run_task("get_config", ...)`, **Then** each
   host's `Result.result` is an instance of the task's output model and the run reports success.
2. **Given** the same registry and an inventory that also contains a `junos` host, **When** the task
   runs, **Then** the `junos` host returns a failed `Result` naming its `(platform, connection)` and
   stating that no implementation is registered — and the `ios`/`eos` hosts still complete.
3. **Given** a call whose parameters do not satisfy the task's input model, **When** the engineer calls
   `run_task`, **Then** the call is rejected before any host is dispatched and no device is contacted.
4. **Given** an implementation that returns a value which is not an instance of the output model,
   **When** the run executes, **Then** that host's result is marked failed with the validation failure,
   and other hosts are unaffected.
5. **Given** a run using the library, **When** it completes, **Then** the returned object is an
   `AggregatedResult` whose `failed`, `failed_hosts` and `raise_on_error()` behave exactly as they do for
   `nr.run()`.

---

### User Story 2 - The same contract, awaited from an event loop (Priority: P1)

An engineer already inside an event loop awaits the same named task the same way they await `nr.arun`,
and a host whose vendor package ships only a sync implementation tells them exactly that instead of
looking like a dispatch miss.

**Why this priority**: The library is being introduced *because* the core is now async-capable. A task
library that only works on the sync path would ship a multi-vendor abstraction that the newest execution
path cannot use, and would have to be redesigned to add it. It is P1 for the same reason `arun` was P1 in
the async feature: embedding is the loudest request behind the work.

**Independent Test**: With the async runner configured, `await nr.arun_task(...)` over a fleet where one
platform has an async implementation and another has only a sync one; assert typed payloads for the
first, the specific colour-mismatch message for the second, that the loop stayed responsive throughout,
and that no coroutine was left unawaited.

**Acceptance Scenarios**:

1. **Given** async implementations registered for a host's `(platform, connection)` and the async runner
   configured, **When** the engineer calls `await nr.arun_task(...)`, **Then** results come back in the
   same `AggregatedResult` shape as the sync path, with the same typed payloads.
2. **Given** a host whose `(platform, connection)` has **only a sync** implementation, **When**
   `arun_task` runs, **Then** that host returns a failed `Result` that names the colour actually
   available and the corrective action — and does so distinguishably from "nothing registered".
3. **Given** a runner with no async path configured, **When** the engineer calls `arun_task`, **Then**
   it fails before any host is dispatched, exactly as `arun` does.
4. **Given** a concurrent coroutine ticking on the caller's loop, **When** `await nr.arun_task(...)` is
   in flight, **Then** that coroutine continues to be scheduled.
5. **Given** one contract and one inventory, **When** the engineer runs it through `run_task` under a
   sync runner and through `arun_task` under the async runner, **Then** the two runs produce equivalent
   results with no colour branching anywhere in the calling code.
6. **Given** an async implementation that requests its transport through the host's async connection
   accessor, **When** the connection cache holds a sync connection of that name, or an async connection
   bound to a different event loop, **Then** the existing async connection error surfaces as that host's
   failed result with its own message intact.

---

### User Story 3 - Abort a change-bearing run up front (Priority: P2)

An engineer about to run a change validates implementation coverage across every target — including
colour — and aborts before execution if any host is uncovered, so a change is never half-applied across a
fleet.

**Why this priority**: It converts partial coverage from a per-host surprise into a decision the operator
makes deliberately. Valuable, but strictly an opt-in gate on top of US1/US2 — the default per-host
failure path already prevents a crash.

**Independent Test**: Run a task with the preflight option over a fleet where exactly one host is
uncovered; assert the call raises, that the raised object identifies every uncovered host and *why* each
is uncovered, and that no device was contacted.

**Acceptance Scenarios**:

1. **Given** a fleet where one host's `(platform, connection)` has no implementation in the colour being
   run, **When** the engineer runs with the preflight option enabled, **Then** the call raises before
   execution and no device is contacted.
2. **Given** that raise, **When** the caller inspects it, **Then** it lists every uncovered host and, per
   host, whether the gap is "nothing registered" or "wrong colour".
3. **Given** full coverage across the fleet, **When** the engineer runs with preflight enabled,
   **Then** the run proceeds exactly as it would with preflight disabled.
4. **Given** the preflight option is not requested, **When** hosts are uncovered, **Then** the default
   per-host graceful failure of US1 applies and the run is not aborted.
5. **Given** a misspelled preflight value such as `"fail-run"`, **When** the engineer calls either entry
   point, **Then** the call raises immediately naming the accepted values — it does **not** fall back to
   the permissive default and quietly run the change unguarded.

---

### User Story 4 - Each host brings its own transport (Priority: P3)

An engineer runs one task across a fleet with no run-level connection, and each host resolves its own
preferred transport from the inventory — so a box that only speaks netmiko and one that prefers scrapli
run the same task in one call.

**Why this priority**: The mechanism ships in v1 because dispatch needs a connection to key on, but the
fully-heterogeneous-fleet journey is the least urgent slice to prove: every earlier story works with an
explicit run-level connection.

**Independent Test**: Give hosts differing `preferred_connection` values — some directly, some inherited
from a group, some from defaults — run a task with no run-level connection, and assert each host ran the
implementation registered for its own resolved connection.

**Acceptance Scenarios**:

1. **Given** hosts declaring different `preferred_connection` values, **When** a task runs with no
   run-level connection, **Then** each host runs the implementation matching its own resolved connection.
2. **Given** a host with no `preferred_connection` of its own but a group or defaults that declares one,
   **When** the task runs, **Then** the inherited value is used, following the same inheritance rules as
   every other inherited host attribute.
3. **Given** an explicit run-level connection **and** hosts with differing `preferred_connection` values,
   **When** the task runs, **Then** the run-level value wins for every host.
4. **Given** no run-level connection and a host with no `preferred_connection` anywhere in its
   inheritance chain, **When** the task runs, **Then** that host fails gracefully with a message naming
   the missing setting.
5. **Given** an inventory containing `preferred_connection`, **When** the inventory is serialised and
   reloaded, **Then** the value round-trips.

---

### Edge Cases

- **A host's `(platform, connection)` has no registered implementation in any colour** → graceful
  per-host failure by default; preflight abort when requested.
- **A host's `(platform, connection)` is registered, but only in the colour the caller did not ask for**
  → graceful per-host failure naming the available colour and the fix. This is the dominant real-world
  case while the plugin ecosystem migrates to async, and the one worst served by a generic "no
  implementation" message. It MUST be a distinct, separately-tested condition.
- **`arun_task` with a sync-only runner configured** → fails before any host is dispatched, as `arun`
  does.
- **`run_task` called from inside a running event loop with the async runner configured** → the existing
  loop-ownership error from the runner applies unchanged; the dispatcher adds nothing and must not
  swallow it.
- **Input fails validation** → the whole call is rejected before any device is contacted, on both entry
  points, and the model's own exception propagates unwrapped.
- **An implementation returns a value that fails output validation** → that host's result is failed with
  the validation failure. On the async path this validation runs on the caller's loop thread; see the
  ceiling in Assumptions.
- **Colour is violated inside an implementation** (a sync implementation returns an awaitable, an async
  one returns an unawaited coroutine) → the existing colour guards apply unchanged; no coroutine is left
  unawaited and no "coroutine was never awaited" warning is the only signal.
- **A cached connection is the wrong colour for the implementation**, or an async connection is reused
  under a different event loop → the existing async connection errors surface as that host's failure with
  their own messages intact, not rewritten or swallowed by the dispatcher.
- **Two packages register different implementations for the same `(name, platform, connection, colour)`**
  → registration conflict, surfaced like the existing plugin-already-registered behaviour. The *same*
  `(name, platform, connection)` in two different colours is **not** a conflict — it is the supported way
  to ship both.
- **A single package registers both colours for one `(platform, connection)`** → supported, and the
  colour of each is derived from the callable, so the two cannot be transposed by a typo in registration.
- **No run-level connection and a host has no `preferred_connection`** → graceful per-host failure naming
  the missing setting.
- **Empty inventory, or a run where every host is uncovered** → completes with an all-failed
  `AggregatedResult` by default; aborts under preflight.
- **A registered task name that does not exist** → rejected before dispatch, like an unregistered plugin.
- **An unrecognised value for the preflight option** → raises immediately, naming the accepted values.
  Never treated as the permissive default (FR-024).
- **Input passed as something other than an instance of the declared input model** → the whole call is
  rejected before dispatch, naming the expected model (FR-007).

## Requirements *(mandatory)*

### Functional Requirements

FR-001 through FR-017 are carried in intent from the source PRD's own FR-001–FR-017. FR-018 onward record
decisions the PRD left open or that follow from the Clarifications above.

- **FR-001**: A task MUST be definable by a name, an input model, an output model, and a Protocol. The
  contract MUST be colour-neutral — one contract serves sync and async implementations alike.
- **FR-002**: The system MUST provide a registry mapping `(name, platform, connection, colour)` to an
  implementation, populated both by explicit registration and by package entry points.
- **FR-003**: The registry MUST derive an implementation's colour from the callable itself at registration
  time. Colour MUST NOT be a hand-supplied argument that can disagree with the function.
- **FR-004**: Users MUST be able to invoke a library task by name from sync code with a typed input.
- **FR-005**: Users MUST be able to `await` the same invocation from inside a running event loop, through
  an entry point whose signature is identical to the sync one. It MUST fail before dispatch when the
  configured runner has no async path, exactly as the existing async run entry point does.
- **FR-006**: The required colour MUST be determined solely by which entry point the caller used. The
  system MUST NOT infer colour from registry contents, and MUST NOT bridge colours implicitly — no
  loop-driving from the sync path, no thread offload from the async path, no loop nesting.
- **FR-007**: The caller MUST pass input as a **single already-constructed input-model instance**, not as
  loose keyword arguments. The system MUST verify it is an instance of the task's declared input model
  once, before any host is dispatched and before any device is contacted, and MUST reject the whole call
  on mismatch. Field-level validation is the model's own, performed at construction, and its exception
  MUST propagate unwrapped. Loose keyword arguments are rejected as a mechanism because the invocation
  methods have keyword parameters of their own (`name`, `connection`, `on_missing`, ...) which would
  shadow any input field of the same name and make it unreachable.
- **FR-008**: The implementation MUST be resolved per host using `(host.platform, resolved_connection,
  required_colour)`.
- **FR-009**: Connection MUST be resolved by precedence: explicit run-level argument, then the host's
  `preferred_connection`, then a graceful per-host failure.
- **FR-010**: Each implementation's return value MUST be validated against the task's output model, and
  the validated instance MUST be exposed as the result payload.
- **FR-011**: A host with no matching implementation MUST be reported as a failed result with an
  actionable message, without aborting the run. The message MUST distinguish *nothing registered for
  `(platform, connection)`* from *registered, but only in the other colour*, and in the latter case name
  the available colour and the corrective action. In the former case the message MUST also list the
  `(platform, connection, colour)` combinations that **are** registered for that task name, so a user can
  see what is available without introspection tooling.
- **FR-012**: Users MUST be able to opt into all-or-nothing preflight that aborts before execution if any
  target lacks an implementation in the required colour, contacting no device.
- **FR-013**: The system MUST support a `preferred_connection` host attribute inherited through groups and
  defaults by the same machinery as every other inherited host attribute, and included in inventory
  serialization.
- **FR-014**: Both entry points MUST execute through the existing runner and processors and return an
  `AggregatedResult`, preserving `failed`, `failed_hosts` and `raise_on_error()`.
- **FR-015**: The per-host task handed to the runner MUST match the runner's colour, so the runner's own
  colour guard never fires on Nornir-generated work.
- **FR-016**: An async implementation MUST obtain its transport through the host's async connection
  accessor and a sync one through the sync accessor. The dispatcher MUST NOT open connections on an
  implementation's behalf, and MUST NOT hold loop-bound state across calls.
- **FR-017**: Connection-colour and event-loop-binding errors raised inside an implementation MUST surface
  as that host's failed result with their own messages intact.
- **FR-018**: The preflight abort MUST carry a structured per-host coverage map identifying, for each
  uncovered host, which of the two gap kinds applies.
- **FR-019**: Core MUST NOT take a new runtime dependency for this feature. The contract mechanism MUST
  require of a declared model only that constructing it from a mapping rejects invalid data and that
  instance identity is checkable — a requirement a standard-library dataclass and a third-party
  validation model both satisfy unchanged. Core MUST NOT import any specific model library.
- **FR-020**: Invoking a task name that is not registered MUST be rejected before dispatch, with the same
  semantics as requesting an unregistered plugin.
- **FR-021**: The feature MUST be additive to the public API — no existing public signature, protocol
  member, default value, or entry-point name may change — so the release is a MINOR version under the
  project's semantic-versioning commitment.
- **FR-022**: The registry MUST be populated from a new entry-point group, so that installing a vendor
  package makes its implementations available with no change to calling code.
- **FR-023**: Documentation MUST cover: defining a contract, authoring and registering an implementation
  in each colour, invoking from both entry points, the connection precedence chain, how to read each of
  the two coverage-gap messages, and how to migrate an existing hand-written platform-dispatch block.
- **FR-024**: The preflight option MUST be validated against its accepted values before anything else
  happens, and an unrecognised value MUST raise, naming the accepted values. It MUST NOT fall through to
  the permissive default: a typo on a safety gate that silently disables the gate is the one failure mode
  in this feature that fails *open*, on a change-bearing run.
- **FR-025**: Each per-host resolution MUST be recorded at debug level with the task name, host, resolved
  platform, resolved connection, colour, and the implementation selected — so a user diagnosing a
  surprising dispatch can see the decision without reading Nornir's source.

### Key Entities

- **Task contract** (new): a named unit carrying an input model, an output model, and a Protocol.
  Colour-neutral. Owned by the task author; the stable interface implementations build against.
- **Implementation** (new): a concrete realization of a contract for one `(platform, connection, colour)`
  triple. Owned by the vendor/driver package. A package may ship both colours for one
  `(platform, connection)`.
- **Implementation protocols** (new): the contract is one object, but the callable shape it accepts comes
  in two — sync and async. These are delivered as **sibling** Protocols, not one Protocol carrying both
  members, for the reason already recorded for connection plugins: `typing.Protocol` has no optional
  members, so a combined Protocol would make every single-colour implementation non-conforming under
  mypy.
- **Task registry** (new): keyed by `(name, platform, connection, colour)`, mirroring the existing plugin
  register and its entry-point auto-registration. Colour is derived, not declared.
- **Host / Group / Defaults** (existing): gain a `preferred_connection` attribute through the existing
  recursive inheritance machinery.
- **Nornir** (existing): gains the two invocation methods — methods on the same object, not a new
  parallel class.
- **Result / MultiResult / AggregatedResult** (existing): reused unchanged as the envelope; the result
  payload is now a validated model instance.
- **Runner / Processor** (existing plugin contracts): unchanged. The feature adds no concurrency and no
  hooks; it composes with what is already there.

## Success Criteria *(mandatory)*

### Measurable Outcomes

- **SC-001**: An engineer runs one logical operation across a fleet of two or more platforms in a single
  call with zero hand-written platform-dispatch branches. *Verified by inspection of the documented
  walkthrough, not by an automated gate — "absence of a branch a user did not write" is not assertable in
  a test. SC-002 is the automatable form of the same claim.*
- **SC-002**: The same call, written once, works from sync code and from inside an event loop with zero
  hand-written colour-dispatch branches in user code. Verified by running one contract and one inventory
  through both entry points and comparing results.
- **SC-003**: A malformed task input is rejected before any device is contacted, on both entry points,
  100% of the time.
- **SC-004**: For every host in a run, the payload is either an instance of the task's output model or a
  failed result carrying an actionable message — never an unvalidated value, never a coroutine object.
- **SC-005**: When a host's only registered implementation is the wrong colour, the failure message names
  the available colour and the corrective action, and is distinguishable from the nothing-registered
  message. Verified by test, not by review.
- **SC-006**: A run against a fleet where hosts lack an implementation never aborts unexpectedly by
  default, and contacts no device under preflight.
- **SC-007**: A new vendor implementation becomes available to both entry points on package install, with
  no change to calling code.
- **SC-008**: Awaiting a library task does not block the caller's event loop — a concurrent coroutine on
  the same loop continues to be scheduled throughout.
- **SC-009**: Running a library task on the async path creates no per-host operating-system thread.
- **SC-010**: Existing users see no behavioural change: the full existing test suite passes unmodified,
  and Nornir's runtime dependency set is unchanged.
- **SC-011**: All five constitution quality gates (`ruff`, `mypy`, `nbval`, `pytest`, `docs`) pass across
  the supported Python matrix (3.10–3.14) and platforms (Linux, macOS, Windows).
- **SC-012**: Every error path in the Edge Cases section produces a message a user can act on without
  reading Nornir's source.

### Rollback

The feature is additive and inert until used: a user who calls neither entry point and registers no
implementations is unaffected. Rollback is not calling it. There is no data migration, no persisted state,
and no cleanup step. The one non-inert change is the new inherited inventory attribute, which is optional
and absent by default.

## Scope

### In Scope

- Phase 1: contract types, the registry with derived colour, sync invocation, input/output validation,
  graceful per-host miss.
- Phase 2: async invocation, colour-aware resolution, colour-mismatch diagnosis.
- Phase 3: opt-in preflight with a structured coverage report.
- Phase 4: `preferred_connection` as an inherited, serialisable inventory attribute.
- A new entry-point group for implementation registration.
- Documentation and tests for all of the above, including one in-tree reference contract and fake
  implementations sufficient to exercise both colours.

### Out of Scope (v1)

- A bundled standard task catalog. v1 defines the mechanism, not a library of concrete tasks in core.
- Concrete vendor implementations. These stay in companion packages.
- Dispatch refinement by OS version or device model.
- Any implicit or explicit sync↔async adapter (D4). Recorded as deferred, not refused.
- Discovery/introspection tooling for listing available tasks and their coverage per colour. Made *more*
  valuable by the colour split, and still not v1.
- Any change to the existing run entry points, or to `Task`/`Result`, beyond payload typing.
- Async-aware processors — already deferred by the async feature and not revisited here.

## Assumptions

Decisions taken here that the source PRD left open, defaults chosen where it was silent, and one premise
of the PRD that turned out to be false:

- **Core stays dependency-free for this feature** (Clarifications). The PRD asserted Pydantic was already
  a core dependency; it is not — `ruamel.yaml` is the only one. Rather than add Pydantic to core, the
  contract requires of a model only what a stdlib dataclass already provides, so a task author may use
  Pydantic and core need not know. This keeps the "New dependency" governance gate **uncrossed** and
  respects the constitution's rule that core must not take a runtime dependency to serve one use case.
  The cost is that Nornir cannot promise a specific validation-error type; it promises *when* validation
  happens and that the author's own error survives (FR-007, FR-019). **This deviates from the PRD's
  stated mechanism and needs maintainer sign-off.**
- **The dispatch key is `(platform, connection, colour)`.** OS version and device model are out of scope,
  and can be layered on later without changing this key.
- **Colour is explicit at the call site and derived at registration.** Never inferred from what happens to
  be installed — otherwise one line of user code drives an event loop or does not depending on the
  environment, which is precisely the failure mode the async colour guards exist to eliminate.
- **Vendor implementations live in companion packages.** Core ships the registry, the contract types, and
  test doubles — not vendor code. Consistent with "thin core, capability at the edge".
- **During the migration period most companion packages will ship one colour, not both.** The library's
  practical usefulness therefore rests more on the quality of the colour-mismatch failure than on any
  dispatch feature, which is why SC-005 is a tested criterion rather than a documentation note.
- **The existing runner/processor/result model is expressive enough to host both entry points without
  changes to the execution core.** The async feature already demonstrated this for `arun`.
- **No new in-tree runner, connection, or inventory plugin is added**, so the constitution's in-tree
  plugin limit is not engaged. The new entry-point *group* is a registry seam, not a plugin.
- **Known ceiling — output validation on the loop thread.** Output validation is CPU work executed on the
  caller's loop thread on the async path. For a large payload (a full running config parsed into a deep
  model) this measurably delays other coroutines. v1 accepts it; the upgrade path is to move validation
  off-thread, or to keep large payloads as opaque string fields. Task authors are told to keep output
  models cheap to validate. Not solved in v1 because the fix is small once a real workload shows it
  matters, and pre-emptively adding a thread hop costs every caller for a problem no caller has reported.
- **Registration is a setup-time activity.** Implementations are registered at import or during
  initialisation, not while a run is in flight. Reads during a run are safe; mutating the registry
  concurrently with a run is unsupported, exactly as it is for every existing Nornir register.
- **The trust model for an implementation package is identical to that for a connection plugin.**
  Installing one puts third-party code in the import path, executed during initialisation, and an
  implementation receives the host's resolved credentials through the connection it opens. That is not new
  — it is precisely the existing connection-plugin arrangement — but it is worth stating, because the new
  entry-point group is a new route into that position.
- **Two governance gates from the PRD are treated as not applicable**: database/migration change and
  authentication/authorization change. The feature has no datastore and handles no credentials beyond
  what connection plugins already receive.
- Gates that **do** apply: additive public-API change (new methods, new inventory field, new registry,
  new Protocols), and the project-principle departure below.

## Dependencies

- **`specs/001-async-core-support`, as delivered.** This spec assumes the async surface is present:
  the async run entry point, the async runner, the async connection protocol, the host's async connection
  accessors, colour enforcement, and the async exception family. Every colour-related requirement here is
  meaningless without it.
- `docs/adr/0001-async-support.md` — the source of three patterns reused verbatim rather than re-derived:
  sibling Protocols for optional capability, the colour rule, and "internal tasks adapt to the runner,
  user tasks are constrained by it".
- The existing plugin register and its entry-point auto-registration mechanism.
- The existing recursive inventory inheritance machinery, for `preferred_connection`.
- **A tracking GitHub issue — required before the first pull request merges, not before implementation**
  (Constitution v1.2.0). This is a significant core change; the issue is also where the two maintainer
  sign-offs belong: the **project-principle departure** (a task registry and contract types living in
  core is a step away from "batteries excluded", even with vendor code staying outside), and the
  **deviation from the PRD's Pydantic mechanism** recorded in Assumptions. Two further questions raised by
  the design critique belong there too: **evidence of user demand** (nothing in the PRD or this spec cites
  an issue, discussion, or in-the-wild example of the hand-written dispatch this replaces — the
  Principle II argument leans on that demand, so it should be recorded rather than assumed), and the
  **entry-point group name** — `nornir.tasks` breaks the `nornir.plugins.*` pattern every existing group
  follows, and the name is frozen once third parties ship against it.
- **No new runtime dependency**, and none expected (FR-019). Whether any new *development* dependency is
  needed is a planning question; none is anticipated, since `pytest-asyncio` is already present.

## Notes on the relationship to `nr.run()`

This feature does not replace or wrap the existing run entry points — it sits beside them. A library task
is dispatched *through* them: the dispatcher resolves an implementation per host, builds one per-host
task of the correct colour, and hands it to the same runner with the same processors. Anything a user can
do with `nr.run()` today keeps working untouched, and a user who never registers an implementation never
encounters the registry. That is what makes the rollback story trivial and the semver verdict MINOR.
