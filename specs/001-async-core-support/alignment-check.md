# Spec / Ask Alignment Check: Async Support in the Nornir Core

**Date**: 2026-07-25
**Feature**: [spec.md](spec.md)
**Verdict**: ⚠️ MINOR DRIFT (proceeding)
**Remediation passes used**: 0 of 2

---

## 1. Source

| | |
|---|---|
| **Source PRD** | <https://docs.google.com/document/d/1fkGl_ZMHkY1bxWGFcGrsYQds31lVGh0ugxBCAv8yucU/edit> |
| **Title** | "PRD: Async support in the Nornir core" |
| **How resolved** | Fetched via the Google Drive MCP tool (`read_file_content`), not WebFetch — the document is a Google Doc and required authenticated access. Retrieved in full, no truncation. |
| **Verbatim copy retained at** | `<scratchpad>/source-prd.md`, used as the comparison base for this check |
| **Inline ask** | The user supplied only the URL; there was no inline PRD content. |

The PRD is substantive — 16 sections including explicit user stories, phased scope, FR-001–FR-006,
SC-001–SC-004, edge cases, governance gates, assumptions, out-of-scope, and three open questions — so
this check is meaningful (decision rule 1 and 2 both satisfied).

---

## 2. Coverage audit

Every requirement-bearing PRD section, and where it landed:

| PRD section | Status | Where |
|-------------|--------|-------|
| Problem Statement (3 blockers + parity gap) | ✅ carried | spec → Problem |
| Solution Overview (incremental, additive, runner-delegated, zero sync change) | ✅ carried | spec → Solution Shape |
| User Stories 1–5 | ✅ all 5 carried, same content and order | spec → US1–US5 |
| Scope: Phase 1 (AsyncRunner + coroutine-aware Task, unblocks 1/3/4) | ✅ carried, story mapping identical | spec → Solution Shape table |
| Scope: Phase 2 (async connection protocol + reference plugin, unblocks 1/5) | ✅ carried | ditto |
| Scope: Phase 3 (`await nr.arun()`, satisfies story 2) | ✅ carried | ditto |
| Scope: Phase 4 (async processor hooks, optional) | ✅ carried, still marked optional | ditto + Assumptions |
| FR-001 … FR-006 | ✅ all six carried verbatim in intent | spec → FR-001…FR-006 |
| Key Entities (Runner, Task, ConnectionPlugin, Host, Nornir) | ✅ all five carried | spec → Key Entities |
| Edge Cases (3 items) | ✅ all three carried | spec → Edge Cases (items 1, 2, 3) |
| SC-001 … SC-004 | ✅ all four carried verbatim in intent | spec → SC-001…SC-004 |
| Implementation Decisions (5 modules) | ✅ all five in the plan | plan.md → Project Structure; research.md D2–D8 |
| Testing Decisions (external behaviour; unit / integration / E2E shapes) | ✅ all carried | research.md D9; tasks T010–T013, T022, T048–T049 |
| Governance Gates (5 listed) | ⚠️ 3 accepted, 2 rejected with reasoning | finding A4 |
| Assumptions (3) | ✅ all three carried | spec → Assumptions |
| Out of Scope v1 (3) | ✅ all three carried verbatim | spec → Out of Scope |
| Open Questions (3) | ✅ all three resolved, each with rationale | spec → Assumptions; research.md D1, D5, D10 |
| Further Notes (ADR reference) | ✅ carried, with the ADR's absence flagged | spec → Dependencies; research.md preamble |

**Nothing in the PRD is missing from the spec.** No requirement, goal, non-goal, user story,
acceptance criterion, or out-of-scope item was dropped or softened.

---

## 3. Findings

Seven differences, none of which withholds or weakens a PRD requirement. All are additions, or changes
the PRD's own constraints force.

| # | Severity | Category | PRD reference | Spec reference | Description |
|---|----------|----------|---------------|----------------|-------------|
| A1 | Medium | changed | Solution Overview: "first an AsyncRunner…; then an async connection-plugin protocol…; then a native `await nr.arun()`" | spec → Solution Shape ("Delivery order is 1 → 3 → 2 → 4"); plan.md → Phase sequencing | **Delivery order resequenced.** The PRD states a sequence (runner → connections → `arun`); the spec ships `arun` second, connections third. Phase *definitions* and their story mappings are untouched — only the shipping order changes, and the change is stated prominently rather than silently. Driven by the critique: `arun` runs under one caller-owned loop, which makes the cross-loop connection defect (A5) structurally impossible, so the connection lifecycle lands on a safe entrypoint. It also delivers US2, the PRD's own "loudest request", in the first release instead of the last. **Fully reversible** — no design element depends on the order, so a maintainer who prefers the PRD's sequence just reorders the PRs. |
| A2 | Low | changed | Implementation Decisions: "Reference async connection plugin (new): **asyncssh/httpx-backed** skeleton for CI + authors" | plan.md → Complexity Tracking; research.md D8; tasks T061 | **Reference plugin is stdlib-only** (`asyncio.open_connection`) rather than asyncssh/httpx-backed. Forced by the PRD's own dependency gate and Constitution II: both libraries would be new *runtime* dependencies on core. The reference still exercises real non-blocking socket I/O, so it remains a credible template. Recorded in Complexity Tracking for sign-off. |
| A3 | Low | changed | FR-004 / Key Entities: "ConnectionPlugin (existing protocol): gains **optional** `aopen`/`aclose`" | spec → Key Entities; plan.md → Complexity Tracking; research.md D7 | **Async members delivered as a sibling protocol**, not as optional members of `ConnectionPlugin`. `typing.Protocol` has no optional members — adding them to `ConnectionPlugin` makes them *required* for structural conformance and breaks every third-party sync plugin under mypy, contradicting FR-004's own second clause ("without breaking existing sync plugins"). The requirement is satisfied; only the mechanism differs. Recorded for sign-off. |
| A4 | Low | dropped | Governance Gates Crossed: "Database schema or migration change"; "Authentication / authorization change" | spec → Assumptions | **Two of five governance gates rejected as inapplicable.** The PRD self-contradicts here: its own Implementation Decisions state "Data / persistence: none", and the feature adds no credential handling beyond what connection plugins already receive. Judged unpruned checklist entries. Rejection is documented explicitly, not silent, so a reviewer can overturn it. The other three gates (additive public-API change, new dependency — resolved as *not* crossed, CI/CD) are accepted. |
| A5 | Low | added | — (absent from the PRD) | spec → FR-015, FR-016; Edge Cases 7–8 | **Two defect-prevention requirements added.** FR-015 (an async connection must not be reachable from a loop other than the one it was opened under) and FR-016 (Nornir's own internal sync tasks must work under an async runner). Both were found by the dual-lens critique reading the actual code, and both are **necessary for PRD Phase 2 to function at all**: without FR-016 `with nornir_object:` raises on exit for every async user, and without FR-015 the PRD's own connection-reuse behaviour breaks silently across runs. Additions in letter, prerequisites in substance. |
| A6 | Low | added | — (absent from the PRD) | spec → FR-017 | **Observability requirement added** — the async runner logs its effective worker count. The weakest of the additions: a diagnosability nicety rather than a prerequisite, motivated by the default of 20 being the most predictable support question the feature generates. One `logger.debug` line (task T028). Trivially removable if judged out of scope. |
| A7 | Low | added | — (implied, not stated) | spec → FR-013 | **Documentation requirement made explicit.** The PRD does not state a documentation requirement, but Constitution V makes docs part of the change and `make docs` / `make nbval` are required gates. Formalising an existing project obligation, not new scope. |

### Expansions that are *not* drift

Recorded so the growth is accounted for rather than looking unexplained:

- **Requirements grew 6 → 17, success criteria 4 → 10, edge cases 3 → 8.** Every FR-001–FR-006 and
  SC-001–SC-004 is carried intact; the additions are FR-007–FR-017 and SC-005–SC-010, covered by
  findings A5–A7 and by the three PRD open questions being resolved (FR-007, FR-008, FR-014).
- **Story priorities (P1/P2) assigned.** The PRD numbers its stories but assigns no priorities. Adding
  them is required by the spec template and changes no story's content.
- **Detail expansion throughout** — acceptance scenarios per story, independent-test criteria,
  invariants, a rollback note, a concurrency-semantics note. The spec is permitted to be longer and more
  precise than the PRD.

---

## 4. Action

**Proceeding.** `tasks.md` is generated and the spec is safe to implement.

No remediation pass was needed: no PRD requirement is missing, weakened, or contradicted. The three
`changed` findings (A1, A2, A3) are each forced by a constraint the PRD itself asserts — its dependency
gate for A2, FR-004's own no-breakage clause for A3 — or, for A1, are a reversible sequencing preference
that leaves every phase definition intact. All three are recorded in plan.md's Complexity Tracking table
for explicit maintainer sign-off rather than being absorbed silently.

### One inconsistency fixed during this check

The spec's Key Entities section still described `ConnectionPlugin` as gaining "optional `aopen`/`aclose`
members" — the PRD's wording, which the plan had already rejected as unimplementable (A3). Spec and plan
therefore disagreed on the mechanism. The entity description now states the sibling-protocol design and
why the PRD's literal reading was not followed. The `Host` and `Nornir` entity lines were also brought up
to date with the members added by the critique fixes.

### Carried to the maintainer, not resolved here

Three items cannot be settled from inside this workflow and are recorded in plan.md → "Open questions
for the maintainer", to be answered on the tracking issue that task T001 gates on:

1. Whether `AsyncRunner` should be in-tree at all — Constitution II caps in-tree plugins, and the only
   strictly-core change Phase 1 needs is `Task.astart`. If external wins, FR-006 must be amended.
2. Whether `async` is the right entry-point name, given it is a Python keyword. Public API from the first
   release; unchangeable without a MAJOR.
3. Whether accepting the PRD constitutes the Principle II approval for two new in-tree plugins.

Plus the two sign-offs above (A2, A3), and the tracking GitHub issue — which constitution v1.2.0
(2026-07-26) makes a **pre-merge** obligation rather than a precondition for implementation. None of these
is an alignment defect.

---

## 5. Addendum — clarification of 2026-07-25 (post-check)

After this check ran, the maintainer directed that async tests use **`pytest-asyncio`** (`strict` mode,
dependency inside PR #1) instead of plain `asyncio.run()` in sync test functions. Recorded in spec.md →
Clarifications; research.md D9 revised.

**Verdict unchanged: ⚠️ MINOR DRIFT.** This does not affect PRD alignment:

- The PRD's **Testing Decisions** section specifies test *levels and shapes* — "exercise external
  behaviour, not the event-loop internals"; unit coverage of semaphore bounding and gather semantics;
  integration against a loopback/echo backend; an E2E run asserting `AggregatedResult` shape parity. It
  names **no test framework**. Every one of those shapes is still delivered, unchanged (tasks T013–T016,
  T025, T051–T052, T056).
- The PRD's **Governance Gates** list "New dependency — pending the anyio vs stdlib asyncio decision".
  That gate is about the *runtime* concurrency library, and it remains resolved as **not crossed**:
  `ruamel.yaml` is still Nornir's only runtime dependency and the anyio rejection stands. A dev-only test
  driver is a different category, and the spec's Assumptions now distinguish the two explicitly.
- No functional requirement, success criterion, user story, phase definition, or scope boundary changed.

The only PRD-adjacent nuance was that the constitution's Quality Gates section required dependency updates
to land in a dedicated PR — a **constitution** question, not a PRD one. That is now moot: constitution
**v1.1.0** (2026-07-26) amended the policy so maintainer approval recorded in the PR is the gate and no
dedicated issue or dependency-only PR is required. The in-PR addition is the sanctioned path, and the
corresponding row in plan.md → Complexity Tracking is retained for traceability only.
