# Specification Quality Checklist: Async Support in the Nornir Core

**Purpose**: Validate specification completeness and quality before proceeding to planning
**Created**: 2026-07-25
**Feature**: [spec.md](../spec.md)

## Content Quality

- [x] No implementation details (languages, frameworks, APIs)
- [x] Focused on user value and business needs
- [x] Written for non-technical stakeholders
- [x] All mandatory sections completed

## Requirement Completeness

- [x] No [NEEDS CLARIFICATION] markers remain
- [x] Requirements are testable and unambiguous
- [x] Success criteria are measurable
- [x] Success criteria are technology-agnostic (no implementation details)
- [x] All acceptance scenarios are defined
- [x] Edge cases are identified
- [x] Scope is clearly bounded
- [x] Dependencies and assumptions identified

## Feature Readiness

- [x] All functional requirements have clear acceptance criteria
- [x] User scenarios cover primary flows
- [x] Feature meets measurable outcomes defined in Success Criteria
- [x] No implementation details leak into specification

## Notes

- Items marked incomplete require spec updates before `/speckit-clarify` or `/speckit-plan`

### Validation notes (iteration 1)

**"No implementation details" / "technology-agnostic" — accepted with a stated exception.**
This feature *is* a change to a Python library's own public API, so its "users" are Python
developers and its user-visible surface is named methods and protocols (`nr.arun()`, `aopen`,
`aget_connection`). Naming those is describing the deliverable, not leaking implementation. The
spec still avoids prescribing internal mechanism: FR-001/FR-008 state "bounded by a configurable
worker count" rather than naming a semaphore, and FR-007 constrains the dependency posture
(stdlib only) without dictating the concurrency primitive. Module layout, class names, and the
semaphore/gather approach are deferred to `plan.md`. Both names carried in from the PRD's own
Key Entities section, so removing them would be drift, not cleanliness.

**Three PRD open questions resolved rather than carried as markers**, per the calling workflow's
instruction to decide autonomously. Each resolution and its rationale is recorded in Assumptions:
stdlib asyncio (constitution Principle II forbids a new core runtime dependency); default worker
count 20 (matches `ThreadedRunner`; the cap protects devices, not the client); processor-hook
async variants deferred to the already-optional Phase 4, with the non-blocking contract documented
now (FR-014).

**Two PRD governance gates rejected as inapplicable** — "Database schema or migration change" and
"Authentication / authorization change" — because the PRD's own implementation notes say
"Data / persistence: none" and no new credential handling is introduced. Recorded explicitly in
Assumptions rather than silently dropped, so a reviewer can overturn the call.

**Open risk flagged, not resolved**: the PRD cites `docs/adr/0001-async-support.md` as the full
design, and that file does not exist in the repository (`docs/adr/` contains only `.gitkeep`).
Recorded under Dependencies. The plan phase must either locate it or reconstruct the design
decisions it was meant to carry.

### Validation notes (iteration 2 — post-critique)

Re-validated after the dual-lens critique
([critiques/critique-20260725-190737.md](../critiques/critique-20260725-190737.md)) added FR-015 through
FR-017, SC-009/SC-010, three edge cases, a rollback note, a concurrency-semantics note, and the
GitHub-issue dependency. All 16 checklist items still pass.

Two of the three Must-Address findings were **defects in the plan's design**, not spec-quality problems,
and were caught only by reading the actual code:

- `Nornir.close_connections` builds a **sync** inner task and submits it through the runner, so the
  colour check would have made `with nornir_object:` raise for every async user (now FR-016).
- Async connections cached across `nr.run()` calls would bind to a loop `asyncio.run` had already closed,
  silently breaking Phase 2's connection reuse on Phase 1's entrypoint (now FR-015).

The third was a constitution violation: no tracking GitHub issue exists, which the Development Workflow
section then required *before code was written* for significant core changes. Recorded under Dependencies
and as a plan gate. It cannot be resolved from inside this workflow — filing it is the maintainer's action.

**Update (2026-07-26)**: constitution v1.2.0 moved this gate to pre-*merge* and explicitly stopped it
blocking prototyping on a branch, so it is no longer a violation at implementation time — it is an
obligation before the first PR merges. #881 "Async Architecture Topics" is the candidate tracker.

**Requirement count grew from 14 to 17 and success criteria from 8 to 10.** The additions are all
constraints the source PRD implies but does not state (its edge-case list stops at three items); none
contradicts it. Verified against the source PRD during the alignment check.

### Validation notes (iteration 3 — post-clarify, 2026-07-25)

Re-validated after the maintainer clarification switching async tests from plain `asyncio.run()` to
`pytest-asyncio` in `strict` mode, with the dependency landing inside PR #1. All 16 checklist items still
pass; no item changed state.

The one item worth re-checking explicitly was **"No implementation details (languages, frameworks,
APIs)"**. The new Clarifications section names a test framework, which is a tooling detail rather than
product behaviour. It stays because a clarification session is required to record its answers verbatim in
the spec, and because the decision has a consequence a reader must know: the test suite mixes async and
sync test styles, and that split is forced by FR-010 rather than chosen. The detail is confined to
Clarifications, Assumptions, and Dependencies — no user story, functional requirement, or success
criterion describes tooling.

**FR-007 was tightened rather than weakened.** It already said "runtime dependency"; it now says so
explicitly enough that nobody reads it as forbidding `pytest-asyncio`. Nornir's runtime dependency set is
unchanged at exactly `ruamel.yaml`, and the anyio rejection stands.

No requirement, success criterion, user story, or scope boundary changed. The PRD says nothing about a
test framework, so this does not affect PRD alignment — recorded in `alignment-check.md`.
