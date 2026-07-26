# Spec/Ask Alignment Check: Task Library

**Date**: 2026-07-26 | **Feature**: [spec.md](./spec.md) | **Remediation passes used**: 0 of 2

## 1. Source

The source-of-truth PRD is a **chain of two documents**, and the distinction matters when reading the
findings below.

| # | Source | Status | Role |
|---|--------|--------|------|
| S1 | Google Doc `1c7tESfiJ5D-ngEPNhi6azKhyops2hoSO-hEG4Ie52AA` — "PRD: Task Library", dated 2026-07-21 | **Fetched successfully** (Google Drive MCP). Contains the **pre-async** PRD only. | The independent, human-authored origin of the ask. |
| S2 | `specs/002-task-library/prd.md` — "PRD: Task Library (async-aligned)", dated 2026-07-26 | Present in-repo; the input this prep run was pointed at. | Agent-authored derivation of S1 against the merged async surface. |

**S2 is not an independent source.** It was written by the assistant earlier in this session, so checking
`spec.md` against it alone would be partly self-referential. Both were therefore compared, with S1 treated
as the authority on intent and S2 as the authority on the async re-derivation the user explicitly asked
for ("create a new PRD ... that align with the new Async capabilities").

**Delivery note, outside the alignment question**: the user asked for the async PRD to be placed in a **new
tab of the Google Doc**. That was not done — the Drive tools available here can read and create files but
cannot create or edit Google Docs tabs, so S2 lives in the repo instead. **S1 is therefore still the only
content in that document**; anyone opening the link will not find the async PRD there. Flagged again in the
completion summary.

## 2. Verdict

⚠️ **MINOR DRIFT (proceeding)**

One deliberate contradiction of a PRD constraint, driven by a false premise in the PRD, plus a set of
additions that are either resolutions of the PRD's own open questions, constitution-mandated, or defects
caught by the design critique. No requirement was dropped, softened, or silently reinterpreted, and no
priority changed.

The contradiction (A1) is **not** silently absorbed: it is recorded in the spec's Clarifications, FR-019,
Assumptions, the plan's Complexity Tracking, and as a maintainer sign-off item in tasks.md T049.

## 3. Findings

| Severity | Category | PRD reference | Spec reference | Description |
|----------|----------|---------------|----------------|-------------|
| **MAJOR** | contradicted | S1 + S2 Assumptions ("Pydantic is acceptable as the contract mechanism", "Pydantic is already used in the inventory model; no new runtime dependency expected"); S1 Implementation Decisions ("Input/output validation surfaces Pydantic `ValidationError`") | Clarifications, FR-019, Assumptions, research D5, plan → Complexity Tracking | **The PRD's premise is false and the spec departs from its stated mechanism.** `pyproject.toml` declares one runtime dependency, `ruamel.yaml>=0.17`; there is no `pydantic` import anywhere under `nornir/`. The `get_validators`/`validate` classmethods on `Nornir` are vestigial pydantic-v1 duck-typed hooks with no import. The spec makes the contract model-agnostic (core requires only "construction rejects bad data" + `isinstance`), so Pydantic works for authors who want it but core takes no dependency. **Consequence the PRD did not anticipate**: the spec cannot promise a `ValidationError` type, only *when* validation happens and that the model's own exception survives. **Needs maintainer sign-off; overturning it is confined to FR-019 and D5.** |
| MINOR | added | — | FR-024, US3 acceptance 5 | `on_missing` must be validated and raise on an unrecognised value. Not in either PRD, which specifies only the two accepted values. Added because the critique found it fails *open*: `on_missing="fail-run"` would silently behave as `"skip"` and run a change unguarded. A safety addition, not scope creep. |
| MINOR | added | — | FR-025 | Per-host resolution must be logged at debug. Not in either PRD. Mirrors the async feature's own FR-017 (log the effective worker count) and answers the "why did it pick that one" question the feature's main failure mode raises. |
| MINOR | added | — | FR-011 (second sentence) | The "nothing registered" message must list what *is* registered. Not in either PRD. Added because both PRDs put discovery tooling out of scope while making "no implementation" the dominant failure mode — this answers the question at the point of confusion without building the deferred API. |
| MINOR | added | — | FR-020, FR-021, FR-022, FR-023 | Unknown task name rejected before dispatch; additive-API/MINOR-semver requirement; entry-point group requirement; documentation requirement. All are elaborations of things the PRDs state as decisions or gates rather than as requirements (S2 states the MINOR verdict and the entry-point mechanism in prose; FR-023 is mandated by Constitution V regardless). |
| MINOR | added | — | SC-010, SC-011, SC-012 | No behavioural change for existing users / all five constitution gates pass / every error path is actionable. Absent from both PRDs; present in `specs/001-async-core-support/spec.md`, which is the house pattern. |
| MINOR | changed | S1 + S2 Key Entities: "TaskRegister ... **Mirrors the existing `PluginRegister` pattern** and its entry-point `auto_register()` mechanism" | research D1, data-model §3, contracts §2 | The spec mirrors `PluginRegister`'s *shape and exception semantics* but deliberately **not its storage**. `PluginRegister.available` is a class attribute shared by every register in the process — verified at planning time (`ConnectionPluginRegister.available is RunnersPluginRegister.available` → `True`), so every task name would enter a namespace shared with every plugin name. A narrowing of the PRD's wording forced by a real bug in the thing it pointed at. |
| MINOR | added | — | tasks.md T050 | A follow-up issue for that `PluginRegister` bug. Explicitly *not* fixed in this feature (it changes shared public state and needs its own semver judgement), but not left undocumented either. |
| INFO | — | S1 dispatch key `(platform, connection)`; S2 dispatch key `(platform, connection, colour)` | FR-008, research D3 | The colour axis is an addition relative to **S1** and a match to **S2**. This is the entire substance of the user's request, not drift. |
| INFO | — | S1 + S2 open questions D1–D5 (S1 has D1–D3) | Clarifications | All five resolved in-spec with reasoning, per the prep skill's instruction to decide autonomously. Resolutions match every PRD "leaning" where one was stated (D1 `AggregatedResult`, D2 `run_task`/`arun_task`, D4 no adapter). |
| INFO | — | S2 API surface: `run_task(name, *, connection=None, params, on_missing="skip")` | contracts §3 | **A drift was introduced during planning and corrected before this check.** The interim design used `**params`, which both departed from the PRD's single-`params` shape and created a real collision — an input field named `name`, `connection`, or `on_missing` would be shadowed by the method's own keyword and become unreachable. Caught as critique E1 and reverted; the spec now matches the PRD. Recorded because the mechanism that caught it (critique before tasks) is the reason this check found nothing here. |

**No findings** in these categories: requirements missing from the spec, acceptance criteria dropped or
softened, priorities reordered, or scope items removed. Every S2 functional requirement FR-001–FR-017 maps
onto a spec requirement of the same intent, and the three prioritised journeys keep their P1/P2/P3 ordering.

## 4. Action

**Proceed.** No remediation pass was run and none is needed:

- The single MAJOR finding is a **deliberate, documented, sign-off-gated** departure from a PRD premise that
  is factually wrong. Re-running `speckit-specify` to "restore alignment" would reintroduce a false
  statement about the codebase, so remediation would make the spec worse, not better. The correct resolution
  path is the maintainer decision recorded in T049 item 2 — not an automated retry.
- Every MINOR finding is an addition that is justified in the artifact where it appears, and none of them
  widens user-visible scope: FR-024, FR-025 and the FR-011 extension are all message/validation/logging
  behaviour inside features the PRD already specifies.
- Nothing was lost from the PRD, which is the failure mode this check exists to catch.

**Carried to the maintainer** (tasks.md T049) rather than resolved here: the Pydantic mechanism, the
Principle II departure, the absence of any cited evidence of user demand, and the `nornir.tasks`
entry-point group name.
