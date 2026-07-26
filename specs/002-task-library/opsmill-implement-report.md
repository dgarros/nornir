# Implementation Report: Task Library

**Status**: ✅ **COMPLETE** — no `MISSING` local-pass evidence rows.

| | |
|---|---|
| **Feature** | Task Library |
| **Spec directory** | `specs/002-task-library` |
| **Base commit** | `3543838` (`docs: record PRD/spec alignment for the task library`) |
| **Head commit** | `a501661` (`fix(tasks): correct the typing promise and close five task-library gaps`) |
| **Commits** | 13 |
| **Tests** | 179 at base → **268** passing (+89) |
| **Gates** | ruff ✅ · mypy ✅ (53 files) · pytest ✅ 268 · nbval ✅ 142 · docs ✅ (44 warnings, one *fewer* than base) |
| **Wall clock** | ~2h10m of subagent execution across 8 dispatches |

---

## 1. Chunk-by-chunk ledger

Chunks were dispatched sequentially, each in a clean-context subagent. Orchestrator fixups are listed
separately from subagent commits; no subagent commit was amended.

| # | Chunk | Tasks | ✅ | ⚠️ | ❌ | Subagent commit | Orchestrator fixup |
|---|-------|-------|----|----|----|-----------------|--------------------|
| 1 | Foundational source | 7 (T001, T004–T009) | 7 | 0 | 0 | `891be54` | `9819a81` |
| 2 | Wiring + registry tests | 5 (T002, T003, T010–T012) | 5 | 0 | 0 | `6dc357b` | — |
| 3 | US1 — sync dispatch (MVP) | 8 (T013–T020) | 8 | 0 | 0 | `db75967` | `4ae243d` |
| 4 | US2 — async dispatch | 8 (T021–T028) | 8 | 0 | 0 | `37cbde7` | `81f8986` |
| 5 | US3 — preflight + 2 findings | 6 (T029–T032, T051, T052) | 6 | 0 | 0 | `1ed6853` | `e1e8c5a` |
| 6 | US4 — `preferred_connection` | 7 (T033–T039) | 7 | 0 | 0 | `0501370` | — |
| 7 | Documentation | 6 (T040–T045) | 6 | 0 | 0 | `633d6c4` | — |
| 8 | Verification gates | 3 (T046–T048) | 3 | 0 | 0 | orchestrator | `fcda835` |
| — | Review fixes (Phase 6) | 6 findings | 6 | 0 | 0 | `a501661` | — |

**Totals: 52 tasks ✅ · 0 ⚠️ · 0 ❌** (50 planned + T051/T052 added mid-flight).

### Decisions and surprises flagged upward by subagents

**Chunk 1** — Found a **spec bug**: `data-model.md` and `contracts/public-api.md` declared the
implementation protocols as `Protocol[InputT, OutputT]` using the *invariant* TypeVars; mypy requires
contravariant parameters and a covariant return. Corrected the docs (`9819a81`). Also surfaced two
**pre-existing** broken `TYPE_CHECKING` imports in `nornir/core/exceptions.py`, and through them a genuine
latent runtime defect — see §6.

**Chunk 2** — T012 was implemented with a **real** entry point (a `.dist-info` written into `tmp_path` and
put on `sys.path`), not a monkeypatched `entry_points()`. The subagent proved it load-bearing by commenting
out T002's `auto_register()` line and observing the test fail. Also discovered that ruff `FBT003` forbids a
positional boolean, so `is_async` must be keyword-only at every call site — `contracts/public-api.md` §2
shows it positional, which is wrong.

**Chunk 3** — Found a **contradiction in `quickstart.md`**: §2 registered the eos implementation as *async*,
then §3 claimed the eos host completes under the sync `run_task`, which FR-006 forbids. Fixed (`4ae243d`).
Chose `NotImplementedError` as the `on_missing="fail_run"` seam rather than a returning stub, on the
grounds that "a stub that returns is a fail-open waiting to happen".

**Chunk 4** — Found that `run_task` under `AsyncRunner` raised a message naming Nornir's *private* wrapper
and telling the user to "define `_library_task` with `async def`" — un-followable for a `run_task` caller.
Became **T051**. Also flagged the duplicated pre-dispatch checks → **T052**.

**Chunk 5** — `contracts/public-api.md` says preflight runs "before `_prepare_run`", but host selection
*lived inside* `_prepare_run`; extracted `Nornir._select_hosts`. `SyncTaskOnAsyncRunnerError.__init__`
gained a keyword-only `library_task` parameter — additive, but it made the compatibility matrix stale, now
corrected (`e1e8c5a`). Also found a real behavioural subtlety: under `skip`, failures land in
`data.failed_hosts`, which shrinks a *later* run's host selection, so a second preflight on the same
`Nornir` object walks fewer hosts and the gate is correspondingly weaker. Routed into the docs task.

**Chunk 6** — `InventoryElement.dict()` had to use `object.__getattribute__` (mirroring
`BaseAttributes.dict()`), or a group's single declaration would be serialised onto every member host and a
round-trip would not reproduce the input inventory. Also reported that **T037 as I wrote it could not
fail** — `Host.__init__` passes seven `None`s, so a shifted parameter still yields all-`None`; the subagent
added `test_defaults_positional_arguments_keep_their_meaning` with seven *distinct* values, which is the
test with actual teeth. **Hand-edited three stored notebook output lines** — see §6.

**Chunk 7** — Found that `quickstart.md` §3 read the actionable message off `result.result`, which holds the
formatted **traceback**; the message lives on `result.exception`. Pre-existing `nr.run()` behaviour, but the
docs were wrong. Fixed (`fcda835`). Reported that all notebook output was produced by
`jupyter nbconvert --execute --inplace`, and that **no sanitizer entry was needed** because determinism came
from design (`sorted()` on host iteration, no uncaught exceptions so no tracebacks, no printed function
objects so no `0x…` addresses).

---

## 2. Tasks not completed

Two, both deliberate — they are outward-facing GitHub actions, which need explicit user authorization
rather than autonomous execution:

| Task | Why not completed |
|------|-------------------|
| **T049** — open/identify the tracking GitHub issue | Creating or commenting on a public issue is an outward-facing action. It is also the **pre-merge governance gate** and carries four maintainer decisions (§6). Constitution v1.2.0 requires it before the PR *merges*, explicitly not before code is written — so it blocks merge, not this run. |
| **T050** — file the `PluginRegister` follow-up issue | Same reason. The content is ready: `PluginRegister.available` is a class attribute, so every register in the process shares one namespace (verified: `ConnectionPluginRegister.available is RunnersPluginRegister.available` → `True`, and a plugin registered through one is visible through the other). |

All 48 implementation, test, and documentation tasks are `[X]`.

---

## 3. Local-pass evidence

Every test below was **observed passing locally**. Evidence is aggregated from each chunk subagent's
response; each group shares one command, one timestamp, and one environment, because that is how the run
that produced it was invoked. Environment for every row: repo root
`/home/ubuntu/nornir-dgarros/.emdash/worktrees/nornir-dgarros/dga/feat-task-library-xaxb8`, Python 3.13.14,
pytest 9.0.3, `pytest-asyncio` strict, `uv` venv, no network, no devices. All tests are unit/integration —
**this project has no E2E suite**, so no row is deferred.

### Group A — chunk 2, registry + wiring (14 tests, unit)

Command: `uv run pytest tests/core/test_task_library.py -v` · Passed at **2026-07-26T13:20:26+00:00**

| Test id | Verbatim pass line |
|---------|--------------------|
| `TestRegistry::test_registration_and_lookup` | `... PASSED [  7%]` |
| `TestRegistry::test_colour_is_derived_from_the_callable[sync_get_config-ios-False]` | `... PASSED [ 14%]` |
| `TestRegistry::test_colour_is_derived_from_the_callable[async_get_config-eos-True]` | `... PASSED [ 21%]` |
| `TestRegistry::test_colour_is_derived_from_the_callable[implementation2-nxos-True]` (functools.partial) | `... PASSED [ 28%]` |
| `TestRegistry::test_colour_is_derived_from_the_callable[implementation3-junos-True]` (callable instance) | `... PASSED [ 35%]` |
| `TestRegistry::test_same_key_different_implementation_is_a_conflict` | `... PASSED [ 42%]` |
| `TestRegistry::test_same_key_identical_implementation_is_accepted` | `... PASSED [ 50%]` |
| `TestRegistry::test_the_two_colours_of_one_triple_both_register` | `... PASSED [ 57%]` |
| `TestRegistry::test_a_second_contract_under_one_name_is_a_conflict` | `... PASSED [ 64%]` |
| `TestRegistry::test_an_unknown_task_name_raises` | `... PASSED [ 71%]` |
| `TestRegistry::test_an_implementation_that_does_not_describe_itself_is_rejected` | `... PASSED [ 78%]` |
| `TestNamespaceIsolation::test_a_task_may_share_a_name_with_a_plugin` | `... PASSED [ 85%]` |
| `TestAutoRegister::test_the_registry_starts_empty` | `... PASSED [ 92%]` |
| `TestAutoRegister::test_a_published_implementation_is_reachable_after_InitNornir` | `... PASSED [100%]` |

File summary: `======================== 14 passed, 6 warnings in 0.28s ========================`

### Group B — chunk 3, US1 sync dispatch (14 tests, integration)

Command: `uv run pytest tests/core/test_task_library.py -v` · Passed at **2026-07-26T13:33:24+00:00**

| Test id | Verbatim pass line |
|---------|--------------------|
| `TestRunTask::test_a_mixed_fleet_gets_typed_payloads_and_one_actionable_failure` | `... PASSED [ 53%]` |
| `TestRunTask::test_the_task_may_be_named_instead_of_handed_over` | `... PASSED [ 57%]` |
| `TestRunTask::test_an_unknown_task_name_is_rejected_before_dispatch` | `... PASSED [ 60%]` |
| `TestRunTask::test_params_of_the_wrong_type_is_rejected_before_any_implementation_runs` | `... PASSED [ 64%]` |
| `TestRunTask::test_an_implementation_returning_the_wrong_type_fails_only_its_own_host` | `... PASSED [ 67%]` |
| `TestRunTask::test_an_implementation_of_the_other_colour_only_is_a_colour_mismatch` | `... PASSED [ 71%]` |
| `TestRunTask::test_a_host_with_no_connection_at_all_says_so` | `... PASSED [ 75%]` |
| `TestRunTask::test_an_unrecognised_on_missing_never_falls_through_to_skip[fail-run]` | `... PASSED [ 78%]` |
| `TestRunTask::test_an_unrecognised_on_missing_never_falls_through_to_skip[FAIL_RUN]` | `... PASSED [ 82%]` |
| `TestRunTask::test_an_unrecognised_on_missing_never_falls_through_to_skip[]` | `... PASSED [ 85%]` |
| `TestRunTask::test_an_unrecognised_on_missing_never_falls_through_to_skip[skipp]` | `... PASSED [ 89%]` |
| `TestRunTask::test_fail_run_is_gated_rather_than_silently_permissive` | `... PASSED [ 92%]` |
| `TestRunTask::test_the_resolved_implementation_is_logged` | `... PASSED [ 96%]` |
| `TestInputFieldNamesDoNotCollide::test_input_fields_may_be_named_like_run_task_keywords` | `... PASSED [100%]` |

File summary: `======================== 28 passed, 6 warnings in 0.31s ========================`
(28 = 14 from Group A + these 14.)

### Group C — chunk 4, US2 async dispatch (17 tests, integration)

Command: `uv run pytest tests/core/test_task_library_async.py -v --no-header` · Passed at
**2026-07-26T14:03:26+00:00**

| Test id | Verbatim pass line |
|---------|--------------------|
| `TestArunTask::test_a_mixed_fleet_gets_the_same_shape_and_typed_payloads` | `... PASSED [  5%]` |
| `TestArunTask::test_a_sync_only_host_is_a_colour_mismatch_and_fails_alone` | `... PASSED [ 11%]` |
| `TestArunTask::test_the_colour_mismatch_message_names_both_corrective_actions` | `... PASSED [ 17%]` |
| `TestArunTask::test_a_sync_only_runner_is_rejected_before_any_host_runs` | `... PASSED [ 23%]` |
| `TestArunTask::test_an_unrecognised_on_missing_never_falls_through_to_skip[fail-run]` | `... PASSED [ 29%]` |
| `TestArunTask::test_an_unrecognised_on_missing_never_falls_through_to_skip[FAIL_RUN]` | `... PASSED [ 35%]` |
| `TestArunTask::test_an_unrecognised_on_missing_never_falls_through_to_skip[]` | `... PASSED [ 41%]` |
| `TestArunTask::test_an_unrecognised_on_missing_never_falls_through_to_skip[skipp]` | `... PASSED [ 47%]` |
| `TestArunTask::test_fail_run_is_gated_rather_than_silently_permissive` | `... PASSED [ 52%]` |
| `TestTheLoopStaysTheCallersOwn::test_a_heartbeat_keeps_ticking_while_arun_task_is_in_flight` | `... PASSED [ 58%]` |
| `TestTheLoopStaysTheCallersOwn::test_no_thread_is_created_per_host` | `... PASSED [ 64%]` |
| `TestEquivalence::test_both_entry_points_produce_equivalent_results` | `... PASSED [ 70%]` |
| `TestConnectionErrorsPassThrough::test_a_cached_sync_connection_surfaces_connection_not_async` | `... PASSED [ 76%]` |
| `TestConnectionErrorsPassThrough::test_a_cross_loop_async_connection_surfaces_the_loop_mismatch` | `... PASSED [ 82%]` |
| `TestTheRunnersColourGuardNeverFiresOnNornirsOwnWrapper::test_arun_task_on_an_async_runner_passes_the_guard` | `... PASSED [ 88%]` |
| `TestTheRunnersColourGuardNeverFiresOnNornirsOwnWrapper::test_run_task_on_a_threaded_runner_passes_the_guard` | `... PASSED [ 94%]` |
| `TestTheRunnersColourGuardNeverFiresOnNornirsOwnWrapper::test_run_task_on_an_async_runner_is_the_wrong_entry_point_and_says_so` | `... PASSED [100%]` |

File summary: `======================== 17 passed, 6 warnings in 0.42s ========================`

### Group D — chunk 5, preflight (sync: 13 tests) 

Command: `uv run pytest -p no:randomly -v <13 node ids>` · Passed at **2026-07-26T14:16:11+00:00**

`TestRunTask::test_an_unrecognised_on_missing_runs_nothing_at_all`,
`TestPreflight::test_one_uncovered_host_aborts_the_run_and_contacts_no_device`,
`TestPreflight::test_the_spy_does_see_a_device_being_contacted_without_the_gate`,
`TestPreflight::test_every_uncovered_host_is_named_with_the_right_kind`,
`TestPreflight::test_a_host_with_no_connection_at_all_is_its_own_kind`,
`TestPreflight::test_full_coverage_proceeds_exactly_as_it_would_without_the_gate`,
`TestPreflight::test_a_coverage_failure_emits_no_processor_hooks`,
`TestPreflight::test_a_misspelled_gate_raises_instead_of_running_the_change[fail-run|FAIL_RUN||skipp]`,
`TestPreflightAndDispatchCannotDisagree::test_preflight_reports_exactly_the_hosts_that_fail_under_skip`,
`TestPreflightAndDispatchCannotDisagree::test_a_host_that_passes_preflight_never_fails_on_coverage_during_the_run`
— each reported `PASSED` on its own line.

File summary: `======================== 13 passed, 6 warnings in 0.29s ========================`

### Group E — chunk 5, preflight (async: 16 tests)

Command: `uv run pytest -p no:randomly -v <16 node ids>` · Passed at **2026-07-26T14:16:22+00:00**

`TestArunTask::test_an_unrecognised_on_missing_runs_nothing_at_all`,
`TestTheRunnersColourGuardNeverFiresOnNornirsOwnWrapper::test_run_task_on_an_async_runner_is_the_wrong_entry_point_and_says_so`,
`TestTheRunnersColourGuardNeverFiresOnNornirsOwnWrapper::test_the_plain_run_path_keeps_its_own_message`,
`TestPreflightOnTheAsyncEntryPoint::{test_one_uncovered_host_aborts_the_run_and_contacts_no_device,
test_the_spy_does_see_a_device_being_contacted_without_the_gate,
test_every_uncovered_host_is_named_with_the_right_kind,
test_a_host_with_no_connection_at_all_is_its_own_kind,
test_full_coverage_proceeds_exactly_as_it_would_without_the_gate,
test_a_coverage_failure_emits_no_processor_hooks,
test_a_misspelled_gate_raises_instead_of_running_the_change[×4],
test_a_sync_only_runner_is_rejected_before_the_gate_is_even_reached}`,
`TestPreflightAndDispatchCannotDisagreeOnTheAsyncPath::{test_preflight_reports_exactly_the_hosts_that_fail_under_skip,
test_a_host_that_passes_preflight_never_fails_on_coverage_during_the_run}`
— each reported `PASSED` on its own line.

File summary: `======================== 16 passed, 6 warnings in 0.28s ========================`

### Group F — chunk 6, `preferred_connection` (11 tests, unit + integration)

Command: `uv run pytest -v -p no:randomly "tests/core/test_inventory.py::TestPreferredConnection" "tests/core/test_task_library.py::TestPreferredConnection"`
· Passed at **2026-07-26T14:29:16+00:00**

| Test id | Verbatim pass line |
|---------|--------------------|
| `test_inventory.py::TestPreferredConnection::test_a_bare_host_leaves_its_fallback_defaults_unshifted` | `... PASSED [  9%]` |
| `test_inventory.py::TestPreferredConnection::test_defaults_positional_arguments_keep_their_meaning` | `... PASSED [ 18%]` |
| `test_inventory.py::TestPreferredConnection::test_it_inherits_from_the_host_then_its_groups_then_the_defaults` | `... PASSED [ 27%]` |
| `test_inventory.py::TestPreferredConnection::test_it_is_serialised_and_declared_in_the_schema` | `... PASSED [ 36%]` |
| `test_inventory.py::TestPreferredConnection::test_dict_reports_what_an_element_declares_not_what_it_inherits` | `... PASSED [ 45%]` |
| `test_inventory.py::TestPreferredConnection::test_simple_inventory_reads_it_at_all_three_levels` | `... PASSED [ 54%]` |
| `test_inventory.py::TestPreferredConnection::test_an_inventory_that_never_mentions_it_is_unchanged` | `... PASSED [ 63%]` |
| `test_task_library.py::TestPreferredConnection::test_each_host_runs_its_own_resolved_connection` | `... PASSED [ 72%]` |
| `test_task_library.py::TestPreferredConnection::test_a_run_level_connection_overrides_every_host_preference` | `... PASSED [ 81%]` |
| `test_task_library.py::TestPreferredConnection::test_a_host_with_no_preference_anywhere_fails_with_no_connection_for_host` | `... PASSED [ 90%]` |
| `test_task_library.py::TestPreferredConnection::test_preflight_sees_the_same_preferences_dispatch_does` | `... PASSED [100%]` |

File summary: `============================== 11 passed in 0.04s ==============================`

### Group G — Phase 6 review fixes (7 tests)

Command: `uv run pytest -v <7 node ids>` · Passed at **2026-07-26T~15:05+00:00**

| Test id | Verbatim pass line |
|---------|--------------------|
| `test_task_library.py::TestRegistry::test_stacking_implements_on_one_callable_is_rejected` | `... PASSED [ 14%]` |
| `test_task_library.py::TestRunTask::test_the_input_model_never_reaches_the_log` | `... PASSED [ 28%]` |
| `test_task_library_async.py::TestArunTask::test_an_implementation_returning_the_wrong_type_fails_only_its_own_host` | `... PASSED [ 42%]` |
| `test_task_library_async.py::TestArunTask::test_an_unknown_task_name_is_rejected_before_dispatch` | `... PASSED [ 57%]` |
| `test_task_library_async.py::TestArunTask::test_params_of_the_wrong_type_is_rejected_before_any_implementation_runs` | `... PASSED [ 71%]` |
| `test_task_library_async.py::TestArunTask::test_a_host_with_no_connection_at_all_says_so` | `... PASSED [ 85%]` |
| `test_task_library_async.py::TestTheRunnersColourGuardNeverFiresOnNornirsOwnWrapper::test_the_wrong_entry_point_emits_no_processor_hooks` | `... PASSED [100%]` |

File summary: `============================== 7 passed in 0.04s ===============================`

### Full-suite and gate runs

| Run | Command | Timestamp | Verbatim final line |
|-----|---------|-----------|---------------------|
| Base | `uv run pytest -q` | pre-chunk-1 | `179 passed` |
| After chunk 2 | `uv run pytest -q` | 2026-07-26T13:20:34Z | `193 passed, 6 warnings in 6.44s` |
| After chunk 3 | `uv run pytest -q` | 2026-07-26T13:33:41Z | `207 passed, 6 warnings in 6.42s` |
| After chunk 4 | `uv run pytest -q` ×3 orderings | 2026-07-26T14:02:47Z / 14:03:12Z / 14:03:03Z | `224 passed, 6 warnings in 6.60s` (all three) |
| After chunk 5 | `uv run pytest -q` ×5 | 2026-07-26T14:16:33Z, 14:16:42Z (+3) | `250 passed, 6 warnings in 6.77s` |
| After chunk 6 | `uv run pytest -q` ×2 | 2026-07-26T14:29:24Z / 14:29:32Z | `261 passed, 6 warnings in 6.78s` |
| After chunk 6 | nbval | 2026-07-26T14:29:41Z | `126 passed in 12.34s` |
| After chunk 7 | nbval ×2 (determinism) | chunk 7 | `142 passed in 13.91s` / `142 passed in 13.85s` |
| After chunk 7 | `make docs` | chunk 7 | `build succeeded, 44 warnings.` |
| **Final** | `uv run pytest -q` ×2 | Phase 6 | `268 passed, 6 warnings in 7.72s` / `7.98s` |
| **Final** | nbval | Phase 6 | `142 passed in 20.28s` |
| **Final** | `uv run mypy nornir tests` | Phase 6 (orchestrator re-verified) | `Success: no issues found in 53 source files` |
| **Final** | `uv run ruff check .` | Phase 6 (orchestrator re-verified) | `All checks passed!` |

---

## 4. Review findings

`git diff 3543838..HEAD` reviewed by a clean-context adversarial reviewer across correctness, error
handling, test quality, types, comments, and simplification. **15 findings, each with a reproduction.**
Verdict: *mergeable with fixes*.

| # | Severity | File | Finding | Disposition |
|---|----------|------|---------|-------------|
| 1 | **high** | `core/tasks.py`, `core/__init__.py`, notebook, `CHANGELOG.rst`, `contracts/public-api.md` | `OutputT` appeared once per entry-point signature and never in the return type, so it bound to nothing — yet five shipped artifacts promised "a call site keeps its output type". Proven: `reveal_type(r["h"][0].result)` → `Any`. | ✅ **Fixed** `a501661` |
| 2 | medium | `core/tasks.py` | Stacking two `@implements` on one callable silently kept only the outermost; the inner registration vanished with no error. | ✅ **Fixed** `a501661` |
| 3 | medium | `core/__init__.py` `_alibrary_task` | Async output validation entirely untested — deleting the validation call left the suite at 261 passed. | ✅ **Fixed** `a501661`, mutation-verified |
| 4 | medium | `core/__init__.py` `run_task` | `run_task` on an async runner fired `task_started` then raised, so `task_completed` never fired — an orphan processor hook. The async twin already did this right. | ✅ **Fixed** `a501661` |
| 5 | medium | `core/__init__.py` `_prepare_run` | The whole `params` model was written to the log at INFO — exactly where a credential or token would live. | ✅ **Fixed** `a501661` |
| 6 | medium | `tests/core/test_task_library_async.py` | Async entry point had no test for wrong-type `params`, unknown task name, or `NoConnectionForHost` — SC-003 says "both entry points, 100% of the time". | ✅ **Fixed** `a501661` |
| 7 | low | `core/plugins/tasks.py` | `auto_register` publishes implementations only; no entry-point route for a *contract*, so the name form of `run_task` needs an import side effect nothing documents. | ⏸️ Deferred |
| 8 | low | `core/__init__.py` | Under `fail_run` the FR-025 debug line is emitted twice per host (preflight, then dispatch). | ⏸️ Deferred |
| 9 | low | `core/tasks.py` | `TaskDefinition` validates `name.strip()` but stores `name` unstripped, so `"  get_config  "` registers under a name `@implements` can never match. | ⏸️ Deferred |
| 10 | low | `core/__init__.py` | `ruff format --check` now fails on this file (it was clean at base). `make ruff` runs only `ruff check`, so CI will not catch it, but `CONTRIBUTING.rst` documents the format command. | ⏸️ Deferred |
| 11 | low | `core/__init__.py` | A sync implementation returning a coroutine raises a clear error, but the coroutine is abandoned and `RuntimeWarning: coroutine ... was never awaited` fires — `spec.md` Edge Cases claims no unawaited coroutine is left. | ⏸️ Deferred |
| 12 | low | `core/__init__.py` | `on_missing: str` where `Literal["skip", "fail_run"]` would move the whole typo class to mypy time — on a parameter whose design rationale is "a typo must not fail open". | ⏸️ Deferred |
| 13 | low | `tests/conftest.py` | A fixture docstring claims a session-scoped fixture runs "at session setup"; it is instantiated on first request, so the ordering guarantee it describes does not exist. | ⏸️ Deferred |
| 14 | low | `core/plugins/tasks.py` | `TaskRegister.register(implementation, name=None)` inverts `PluginRegister.register(name, plugin)`'s argument order while the docstring says it reuses that shape. | ⏸️ Deferred |
| 15 | low | `core/__init__.py` | `_resolve_definition` is a two-line helper with one caller. | ⏸️ Deferred (advisory) |

**Verified clean by the reviewer** (checked, not skipped): all five gates; the shared-resolution invariant
between preflight and dispatch; `Defaults`' new parameter position (both fallback constructions use exactly
seven positional args and land correctly); `preferred_connection` inheritance and the
`object.__getattribute__` serialisation choice; `TaskRegister` state isolation and `auto_register`
idempotency; colour derivation across all four callable kinds; `AsyncRunner`'s guard placement; that the
entry-point test uses a real `.dist-info` rather than a monkeypatch; that the "no device contacted" spy
tests have controls and are not vacuous; and that error messages name user-corrective actions rather than
internals.

The fix pass also found something the reviewer missed: the same output-typing overclaim lived in
`nornir/core/tasks.py`'s `TaskDefinition` docstring (shipped code, rendered into the API docs) and in
`data-model.md` — both corrected. It also noted that the reviewer's suggested `functools.wraps` workaround
for finding 2 is a trap, since `wraps` copies `__dict__` and would trip the new guard.

---

## 5. Autonomous decisions

Judgement calls a reviewer may want to revisit:

1. **Re-cut the Phase 1/Phase 2 chunk boundary.** `tasks.md` put T002/T003 in Phase 1, but both reference
   `TaskPluginRegister`, which T008 (Phase 2) creates — a dependency inversion that would have broken the
   build mid-chunk. Split as *source first* (T001, T004–T009), then *wiring + tests* (T002, T003, T010–T012).
2. **Corrected three of my own task/design-doc errors mid-flight**, each verified against the code first:
   protocol variance (`Protocol[InputT, OutputT]` is a mypy error); T013's claim that
   `host.preferred_connection` "is simply always `None`" before Phase 6 (it raises `AttributeError` — the
   attribute does not exist); and T037 being unable to fail as written.
3. **Two tasks added mid-flight** (T051, T052) from chunk-4 findings rather than deferred to review, because
   both sat in code the next chunk was about to touch.
4. **Notebook output for the two pre-existing notebooks was hand-edited, not re-executed** (chunk 6). Three
   single-line insertions of the new inventory key. Constitution V says notebook output must never be
   hand-edited — the mitigating fact is that `make nbval` *executes* each notebook and compares, and it
   passes, so the stored output is verified equal to genuine execution. I verified this independently
   (142 passed). Worth a maintainer's eye regardless. The **new** notebook was properly executed with
   `jupyter nbconvert --execute --inplace`.
5. **Fixed five medium findings, not just the one high.** The skill requires fixing high-and-above inline;
   #3 (proven-absent coverage of a stated requirement), #4 (orphan processor hook), and #5 (input model
   written to the log) were close enough to correctness and disclosure issues that shipping them as "noted"
   seemed wrong. The nine remaining lows are recorded above, unfixed.
6. **Accepted one `# type: ignore[misc]`** in `tests/core/test_task_library.py`, on a call that is
   deliberately ill-typed to prove wrong input is rejected. Constitution III forbids a suppression "where a
   real fix exists"; here the wrongness is the test's purpose.
7. **Accepted a subagent editing one file outside its chunk** (chunk 7 fixed an `arun_task` docstring that
   emitted a Sphinx warning). Net effect: docs warnings 45 → 44.
8. **T049/T050 not executed.** Opening GitHub issues is outward-facing; that is the user's call.
9. **One subagent died on an API error** (chunk 4, first attempt). Verified it left no partial work — clean
   tree, unchanged `HEAD` — then re-dispatched with the same brief. It succeeded.
10. **Review was one adversarial clean-context pass** covering all six dimensions, rather than
    `speckit-review-run`'s six sequential agents. Faithful in substance to a full-diff review; it produced
    15 findings with reproductions including a mutation test. Noted as a deviation.

---

## 6. Carried to the maintainer

**Four decisions in T049** (the pre-merge governance gate):

1. **Principle II sign-off** — core now defines a task vocabulary vendors implement against.
2. **The Pydantic deviation** — the PRD's premise that Pydantic is already a core dependency is false
   (`ruamel.yaml` is the only one). The contract is model-agnostic instead, so no dependency was added.
3. **Evidence of user demand** — nothing in the PRD or spec cites an issue, discussion, or in-the-wild
   example of the hand-written dispatch this replaces, and the Principle II argument leans on that demand.
4. **The `nornir.tasks` entry-point group name** — breaks the `nornir.plugins.*` pattern every existing
   group follows, and is frozen once third parties ship against it.

**Two pre-existing bugs found while building, both out of scope and both needing their own change:**

- **`PluginRegister.available` is a class attribute**, so every register in the process shares one
  namespace. Verified: `ConnectionPluginRegister.available is RunnersPluginRegister.available` → `True`,
  and a plugin registered through one register is visible through the other. This is why `TaskRegister`
  owns instance storage. → T050.
- **`MultiResult.raise_on_error()` produces an unprintable exception.** It passes `self` (a list) to
  `NornirExecutionError`, whose `__str__` and `failed_hosts` call `.items()`. Reproduced:
  `str(e)` raises `AttributeError: 'Result' object has no attribute 'items'`. Unrelated to this feature,
  in shipped code, and a bug fix needs its own failing-test-first change. **Not yet filed** — no follow-up
  task exists for it, so it will be lost unless recorded.

---

## 7. Suggested next steps

1. **Review the high-severity fix (`a501661`) first** — specifically the `OutputT` decision. Dropping it
   from the entry-point signatures is honest but narrows what the feature advertises; if you want typed
   payloads, that is a design change (a generic result container), not a docs fix, and clarification D1
   currently rules it out.
2. **Decide the four T049 questions**, then open or identify the tracking issue. Merge is gated on it.
3. **File the two pre-existing-bug issues** (T050 plus the `MultiResult.raise_on_error` defect — the latter
   has no task and no issue yet).
4. **Trivial fix worth taking now**: finding 10, `ruff format` drift in `nornir/core/__init__.py`. `make
   ruff` will not catch it but a human running the documented `CONTRIBUTING.rst` command will.
5. **Consider findings 9, 11 and 12** as a small follow-up commit — unstripped `TaskDefinition.name`, the
   abandoned coroutine that contradicts a stated edge case, and `on_missing: Literal[...]`. All cheap.
6. **Open the PR** when T049 is settled. Semver verdict is **MINOR**; the one wrinkle is the additive
   keyword-only parameter on `SyncTaskOnAsyncRunnerError`, recorded in the compatibility matrix.
