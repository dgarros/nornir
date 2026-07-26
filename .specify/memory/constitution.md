<!--
Sync Impact Report — v1.2.0 (current)
=====================================
Version change: 1.1.0 → 1.2.0
Bump rationale: MINOR. A second process gate in "Development Workflow" is relaxed on the same
principle as v1.1.0: the obligation is kept, the point at which it binds is moved to the pull request.
Not MAJOR — no numbered principle is removed or redefined, and the change is backward-compatible:
anything compliant under 1.1.0 (issue opened before code) is still compliant under 1.2.0.

Modified sections:
  Development Workflow → the significant-core-changes gate

  Was: "Significant changes to the core MUST begin as a GitHub issue so the design can be discussed
        before code is written."
  Now: a tracking issue MUST exist before the PR *merges*; opening it early is encouraged but is not
        a precondition for writing code, and prototyping/spiking on a branch MUST NOT be blocked
        waiting for one.

Rationale for the amendment: "before code is written" inverts how design actually gets settled on a
project like this. A prototype is frequently what makes a design arguable — requiring the issue first
forces contributors to describe a design they have not yet tested, or to write code in violation of
the constitution and backfill the paperwork. Moving the gate to merge keeps the real guarantee (no
significant core change lands without an open, recorded design discussion) and drops the part that
only constrained exploration.

Note: this also removes an inconsistency rather than creating one. CONTRIBUTING.rst has always said
only that opening an issue is "recommended" before significant core changes — the v1.0.0 constitution
was stricter than the document it was derived from. 1.2.0 closes that gap.

Templates and dependent artifacts propagated:
  ✅ CONTRIBUTING.rst — line 64 ("recommended") already matches the relaxed rule; wording sharpened
     to state explicitly that the issue is required before merge.
  ✅ .specify/templates/ — verified: no references to the issue gate.
  ✅ specs/001-async-core-support/ — T001 rewritten from a hard blocking gate to a pre-merge gate;
     plan.md "Pre-implementation gate" retitled and rescoped; spec.md Dependencies updated.
     Implementation is no longer blocked on the issue.

Deferred TODOs: none.

-----------------------------------------------------------------------------------------------
Sync Impact Report — v1.1.0 (historical)
=====================================
Version change: 1.0.0 → 1.1.0
Bump rationale: MINOR. The dependency policy in "Quality Gates and Tooling" is materially relaxed:
the absolute requirement that dependency updates land in their own dedicated pull request is replaced
by a maintainer-approval gate. Not MAJOR because no numbered principle is removed or redefined, and
the change is backward-compatible — nothing that was compliant under 1.0.0 becomes non-compliant.
Not PATCH because the obligation genuinely changes rather than being reworded.

Modified sections:
  Quality Gates and Tooling → dependency policy, bullets 3 and 4

  Was: "Dependency updates MUST land in their own dedicated pull request. A feature or fix PR MUST
        NOT change dependency versions or uv.lock beyond what its own code strictly requires."
  Now: maintainer approval recorded in the PR is the gate; no dedicated issue or dependency-only PR
        is required; a feature PR may carry the dependency change its own code needs, limited to
        what that code requires and called out for review. Bulk pre-release refreshes SHOULD still
        land separately, preserving the one part of the old rule that has independent value —
        keeping lockfile churn out of behavioural diffs.

Rationale for the amendment: the old rule forced process overhead into the middle of development.
A feature that legitimately needs a new dependency had to stop, open a separate PR, and wait for it
to merge before its own tests could run. The thing actually worth gating on is maintainer judgement
about whether the dependency belongs at all — not the mechanics of which PR carries it.

Templates and dependent artifacts propagated:
  ✅ CONTRIBUTING.rst — "Updating dependencies" step 1 rewritten to match; it was the origin of the
     old rule, and the Governance section requires it be corrected where it conflicts.
  ✅ .specify/templates/plan-template.md — no dependency-policy gate to update (Constitution Check
     is a generic slot filled at plan time).
  ✅ .specify/templates/spec-template.md, tasks-template.md, checklist-template.md — verified: no
     dependency-policy references.
  ✅ specs/001-async-core-support/ — plan.md Complexity Tracking and research.md D9 updated; the
     in-PR pytest-asyncio addition is no longer a deviation under 1.1.0.

Deferred TODOs: none.

-----------------------------------------------------------------------------------------------
Sync Impact Report — v1.0.0 (historical)
=====================================
Version change: (unversioned template) → 1.0.0
Bump rationale: Initial ratification. The file was still the shipped Spec Kit template with
all placeholder tokens unfilled; this is the first concrete adoption, so MAJOR = 1.

Principle count: 6 (template ships 5). Backward compatibility was split out from documentation
because they are distinct obligations — one is an API contract with the third-party plugin
ecosystem, the other is a CI quality gate.

Modified principles:
  [PRINCIPLE_1_NAME] → I. Python-First, No DSL (NON-NEGOTIABLE)
  [PRINCIPLE_2_NAME] → II. Thin Core, Capability at the Edge
  [PRINCIPLE_3_NAME] → III. Typed and Statically Verified
  [PRINCIPLE_4_NAME] → IV. Tested Across the Whole Support Matrix
  [PRINCIPLE_5_NAME] → V. Executable, Current Documentation
  (added)            → VI. Stable Public API, Semantic Versioning

Added sections:
  [SECTION_2_NAME] → Quality Gates and Tooling
  [SECTION_3_NAME] → Development Workflow

Removed sections: none

Templates requiring updates:
  ✅ .specify/templates/plan-template.md — "Constitution Check" is a generic
     "[Gates determined based on constitution file]" slot filled at plan time; no edit needed.
  ✅ .specify/templates/spec-template.md — no constitution-driven mandatory sections added.
  ✅ .specify/templates/tasks-template.md — principle-driven task types (typing, matrix tests,
     docs/notebooks) are already covered by existing categories.
  ✅ CONTRIBUTING.rst — no contradiction; this document was derived from it. It stays silent on
     branch naming, commit format, and PR target, which the Development Workflow section adds
     rather than overrides.
  ✅ spec-template.md / tasks-template.md / checklist-template.md — verified: no constitution or
     principle references to keep in sync.

Deferred TODOs: none. RATIFICATION_DATE is the adoption date of this governance document
(2026-07-25), not the project's inception (2018).
-->

# Nornir Constitution

## Core Principles

### I. Python-First, No DSL (NON-NEGOTIABLE)

Nornir is a library driven from Python, not a runtime configured by a bespoke language.
Features MUST be expressed as Python objects, functions, and types that users call directly.

The project MUST NOT introduce a domain-specific language, a template-driven execution engine, or
YAML/JSON-defined control flow for describing automation behaviour. Inventory *data* may be
declarative — `SimpleInventory` reads YAML — but automation *logic* may not be.

Every change MUST preserve debuggability with stock Python tooling: a user MUST be able to add
`import pdb; pdb.set_trace()` and step directly into task execution, and tracebacks MUST point at
real user code rather than an interpreter layer.

**Rationale**: This is why Nornir exists. Every DSL-based framework trades this away, and
recovering it later is impossible once control flow lives outside Python.

### II. Thin Core, Capability at the Edge

The core owns three things and no more: inventory modelling, task dispatch and concurrency, and the
plugin registry. Anything that speaks to a specific device, protocol, vendor, or external system
MUST ship as a separate package discovered through the `nornir.plugins.*` entry points.

In-tree plugins are limited to the reference implementations already present: `SimpleInventory`,
`SerialRunner`, and `ThreadedRunner`. Adding another in-tree plugin requires maintainer approval.

The core MUST NOT take a new runtime dependency to serve a single plugin's use case. New runtime
dependencies require explicit maintainer approval and a recorded justification.

**Rationale**: 3.0.0 deliberately unbundled plugins so the ecosystem could move faster than core
and so a broken vendor library could not block a core release.

### III. Typed and Statically Verified

All new and modified code MUST carry complete type annotations and MUST pass `make mypy` under the
repository's configured strictness (`disallow_untyped_defs`, `disallow_any_generics`,
`disallow_untyped_calls`, `warn_return_any`, and the rest of `[tool.mypy]`). `make ruff` MUST pass.

The suppression lists in `pyproject.toml` marked "should be removed once the code has been updated"
are a debt ledger, not a licence. Changes MAY remove entries and MUST NOT add to them without a
comment stating why. A `# type: ignore` or `# noqa` MUST NOT be used where a real fix exists.

**Rationale**: Nornir is a typed library that other packages build against; its annotations are
part of its public surface, and silent erosion of them degrades every downstream plugin.

### IV. Tested Across the Whole Support Matrix

Every behavioural change MUST arrive with tests. A bug fix MUST include a test that fails before
the fix and passes after it.

`make pytest` MUST pass on every supported Python version (3.10 through 3.14) and every supported
platform (Linux, macOS, Windows). Windows is a first-class target, not best-effort: code MUST NOT
assume POSIX path separators, unlimited path lengths, or shell semantics.

Work that genuinely cannot be exercised on a platform MUST state that explicitly in the pull
request rather than being silently skipped.

**Rationale**: Nornir runs inside operators' production environments across the full matrix, and
the matrix in CI is the only honest statement of what is actually supported.

### V. Executable, Current Documentation

Documentation is part of the change, not a follow-up. `make docs` (Sphinx) and `make nbval`
(notebook output verification) MUST pass; a change that breaks either is incomplete.

User-visible changes MUST update the relevant page under `docs/` and add a `CHANGELOG.rst` entry.
Tutorial and how-to notebooks MUST contain genuine verified output — never hand-written, edited, or
stale sample output.

**Rationale**: Notebook outputs are executed in CI precisely so documentation cannot drift away
from behaviour. Prose that is not executed is prose that will eventually lie.

### VI. Stable Public API, Semantic Versioning

The public API is everything importable from `nornir` without a leading underscore, plus the plugin
contracts `ConnectionPlugin`, `InventoryPlugin`, `RunnerPlugin`, `Processor`, and
`TransformFunction`.

These contracts are `typing.Protocol` definitions: third-party plugins satisfy them structurally
without subclassing. Changing a signature therefore breaks every conforming plugin at once, with no
inheritance error to catch it. Signature changes MUST be treated as breaking.

Releases follow semantic versioning — MAJOR for breaking changes, MINOR for backward-compatible
additions, PATCH for fixes. A breaking change MUST ship in a MAJOR release accompanied by an
upgrade guide under `docs/upgrading/`. Deprecations MUST emit a warning for at least one MINOR
release before removal.

**Rationale**: An ecosystem of third-party plugins pins against these interfaces, and structural
typing means breakage surfaces at the user's runtime rather than at import.

## Quality Gates and Tooling

`uv` is the only supported dependency and environment manager. Contributors set up with
`uv sync --locked`. `uv.lock` is committed and MUST stay consistent with `pyproject.toml`.

`make tests` is the authoritative gate. It runs `ruff`, `mypy`, `nbval`, `pytest`, and `docs`, and
all five MUST pass before a pull request merges. `make docker-tests` reproduces the CI Linux
environment locally for changes that behave differently outside it.

Dependency policy:

- Runtime dependencies pin to the major version when the upstream project follows semver, and to an
  exact version when it does not.
- Development dependencies are unpinned (`*`), except `ruff`, which is pinned exactly so that
  formatting and lint results are reproducible across contributors and CI.
- Adding, removing, or changing a dependency requires **maintainer approval**, recorded in the pull
  request that makes the change. Approval is the gate — a dedicated issue or a separate
  dependency-only pull request is NOT required, and development MUST NOT be blocked waiting for one.
  A feature or fix PR MAY carry the dependency change its own code needs, provided the change is
  limited to what that code actually requires and is called out explicitly for review.
- Dependencies are refreshed deliberately ahead of a release rather than opportunistically. A bulk
  refresh unrelated to any feature SHOULD still land on its own, so that a lockfile churn diff is
  never mixed into a behavioural change.

These pinning rules may be broken for a compelling, stated reason — but the reason MUST be recorded
in the pull request.

## Development Workflow

`develop` is the integration branch and the target for pull requests. Work happens on a branch
named for its intent (`feat/`, `fix/`, `docs/`, `chore/`, `refactor/`). Nobody commits directly to
`develop`, `main`, or a release branch.

Significant changes to the core MUST have a tracking GitHub issue **before the pull request merges**,
so the design is discussed and recorded in the open. Opening it early is encouraged — the discussion is
most useful before the design sets — but it is **not** a precondition for writing code. Prototyping,
spiking, and exploratory work on a branch MUST NOT be blocked waiting for an issue: the point of a
branch is to be able to build the thing that makes the design arguable in the first place.

Bug reports MUST include reproduction steps; an unreproducible bug cannot be fixed or
regression-tested, and reproduction is the contributor's responsibility to supply.

Commit messages follow Conventional Commits (`feat:`, `fix:`, `docs:`, `chore:`, `ci:`, `style:`).
Every pull request MUST pass the full CI matrix and receive maintainer review before merge.

For work planned through Spec Kit, the `.specify/` workflow (specify → plan → tasks → implement)
produces artifacts under `specs/`, and the Constitution Check in `plan-template.md` MUST be
evaluated against the principles above before Phase 0 research and again after Phase 1 design.

## Governance

This constitution supersedes conflicting practice elsewhere in the repository. Where guidance in
`CONTRIBUTING.rst` or `docs/` contradicts it, this document prevails and the other MUST be
corrected.

Amendments require a pull request that states the rationale, updates the version line below, and
propagates the change to dependent artifacts (`.specify/templates/`, `CONTRIBUTING.rst`, and any
affected documentation).

Versioning of this document:

- **MAJOR** — a principle is removed or redefined in a backward-incompatible way.
- **MINOR** — a principle or section is added, or guidance is materially expanded.
- **PATCH** — clarification, wording, or typo fixes that do not change meaning.

Compliance is a review responsibility: reviewers MUST verify that a pull request satisfies the
principles above. Any deliberate deviation MUST be recorded in the pull request with its
justification and, when it affects design, in the Complexity Tracking table of the feature's
`plan.md`.

**Version**: 1.2.0 | **Ratified**: 2026-07-25 | **Last Amended**: 2026-07-26
