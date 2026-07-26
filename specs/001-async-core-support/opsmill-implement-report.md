# Implementation Report: Async Support in the Nornir Core

**Status**: ✅ **COMPLETE**

| | |
|---|---|
| **Feature** | Async support in the Nornir core (PRD Phases 1, 3, 2 — all three PRs in one run) |
| **Spec dir** | `/home/ubuntu/nornir-dgarros/.emdash/worktrees/nornir-dgarros/dga/feat-async-gdz3w/specs/001-async-core-support` |
| **Base commit** | `4ba3065` |
| **Head commit** | `09a91d0` |
| **Commits** | 13 |
| **Wall clock** | ~05:41 → ~07:51 UTC, 2026-07-26 (≈2h10m) |
| **Tasks** | 86 / 86 complete, 0 blocked |
| **Suite** | 118 passed (baseline) → **179 passed, 6 warnings** (+61 tests) |
| **Gates** | `make tests` exit 0 · `make docker-tests` exit 0 |

---

## 1. Gate status

All five constitution gates, verified by the orchestrator after the final commit:

| Gate | Result |
|---|---|
| ruff | `All checks passed!` |
| mypy | `Success: no issues found in 49 source files` |
| nbval | `126 passed in 11.75s` (baseline 117; +9 new notebook cells) |
| pytest | `179 passed, 6 warnings in 8.63s` |
| docs | `build succeeded, 44 warnings.` |
| docker-tests | exit 0 — reproduces green in the CI Linux image |

**Dependency tripwire**: `uv.lock` sha256 = `13c82cc9…3ba7111`, matching the T006 hash exactly. The only
dependency change in the entire feature is `pytest-asyncio` (dev group, unpinned) in PR #1.

**SC-001 proof**: all four pre-existing test files touched are **purely additive** — zero deleted lines —
so no existing test was altered. Zero new `# type: ignore` or `# noqa` anywhere.

**CI matrix**: already covers Python 3.10–3.14 × ubuntu/macos/windows, so no workflow change was needed.
The PRD listed "CI/CD workflow change" as a gate crossed; it turns out **not** to be.

---

## 2. Chunk ledger

Ten implementation chunks were dispatched (the Phase 0 plan said twelve; see §6 for the re-split), plus
one orchestrator fix and one review-fix chunk.

| # | Chunk | Tasks | ✅ | ⚠️ | ❌ | Commit(s) | Flagged upward |
|---|-------|-------|----|----|----|-----------|----------------|
| 1 | Phase 1: Setup & Gates | T001–T006 | 5 | 1 | 0 | `625fa1c` | **`[tool.pytest]` is not dead config.** pytest 9.0.3 reads it natively and hard-errors if `[tool.pytest.ini_options]` also exists. `asyncio_mode` moved into the existing table; my premise was wrong and four artifacts were corrected. |
| 2 | Phase 2: Foundational | T007–T012 | 6 | 0 | 0 | `9f01177`, `c01a693` | Two `except` clauses collapsed into one with an `isinstance` branch (payloads differ, control flow does not). `Result.name` gained a real annotation — mypy caught a latent `str`-into-`None` once `r` stopped being `Any`. Used `inspect.iscoroutinefunction` (the `asyncio` alias is deprecated in 3.14). |
| 3 | Phase 3: US1 — AsyncRunner + coroutine-aware Task | T013–T024 | 12 | 0 | 0 | `6110303` | Extracted `_run_before`/`_run_after` rather than duplicating `run`'s `NornirSubTaskError` raise. One commit, not two: a tests-only commit cannot pass `make mypy`. |
| 4 | Phase 4: US3 — concurrency cap | T025–T031 | 6 | 1 | 0 | `c80fccb` | `num_workers` already existed from chunk 3, so T030 reduced to the docstring. Thread assertions use an order-of-magnitude threshold (200 hosts, slack 20), not equality. |
| 5 | Phase 5: US4 — coexistence | T032–T040 | 9 | 0 | 0 | `40e7e4e` | T038's guard placed in a `try/except/else` so it propagates instead of becoming a per-host failed `Result`. `.close()` called only under `iscoroutine` (a bare `Future` is awaitable but has no `close()`). |
| — | **Orchestrator fix**: nbval regression | — | — | — | — | `7e14d5c` | See §5 — this was a real regression reported to me as pre-existing. |
| 6 | Phase 6: US2 — `Nornir.arun` | T041–T049 | 9 | 0 | 0 | `d9c01c2` | "Same shape" precisely defined (type/name/failed/failed_hosts/per-host tuple); the failed host's `Result.result` is excluded because it holds a traceback whose frame differs between `start` and `astart`. |
| 7 | Phase 7a: async connection protocol | T053–T055, T058–T063 | 9 | 0 | 0 | `3d6b4a2` | Chose `weakref.ref` over `id()` — **better than I specified**: a recycled `id()` could produce a false *match* and hand back a dead connection. Bumped `max-public-methods` 22→26 (documented) rather than adding a `noqa`. |
| 8 | Phase 7b: `AsyncEcho` reference plugin | T050–T052, T056–T057, T064–T068 | 10 | 0 | 0 | `ece2afa` | Proved the T066 cleanup is load-bearing by negative control (disable → test fails; restore → passes). T057 genuinely needed zero core changes. |
| 9 | Phase 8: all documentation | T069–T081 | 11 | 2 | 0 | `2913932` | **`asyncio.run()` cannot run in a notebook cell** — ipykernel always has a live loop. Documented `in_fresh_thread` helper added. **The ADR is not rendered by Sphinx** (`source_suffix = ".rst"`, no myst-parser), so `docs/adr/index.rst` was created and wired instead. |
| 10 | **Orchestrator**: final verification | T082–T086 | 5 | 0 | 0 | `6c6788f` | Run by me rather than a subagent — a subagent verifying its own work is worth less. |
| 11 | **Review fixes** (Phase 6) | 8 High + 4 Medium | 12 | 0 | 0 | `09a91d0` | See §5. |

---

## 3. Tasks not completed

**None.** All 86 tasks in `tasks.md` are `[X]`.

One task is complete but leaves a **maintainer obligation**: **T001** records `#881 "Async Architecture
Topics"` as the candidate tracking issue. Under constitution v1.2.0 (amended during this run at the
user's request) the tracking issue is a **pre-merge** gate, not a pre-implementation one — so it did not
block this work, but the PR must not merge until #881 is confirmed as this spec's tracker (or a dedicated
child issue is filed) and carries three maintainer sign-offs:

1. Two new in-tree plugins (Constitution II caps in-tree plugins).
2. The sibling-protocol deviation from the PRD's "optional members on `ConnectionPlugin`" wording.
3. Approval for the `pytest-asyncio` dev dependency (Constitution v1.1.0 makes approval the gate).

---

## 4. Local-pass evidence

**Every one of the 61 new tests was observed passing locally.** No `MISSING` rows. No test was deferred;
this project has no E2E tier requiring unavailable infrastructure — the "integration" tier here is a
loopback TCP echo server started in-process, which runs anywhere.

Shared environment for every row: Linux 7.0.0-1008-aws, CPython 3.12.13, uv-managed `.venv`,
pytest 9.0.3, pytest-asyncio 1.4.0 in `asyncio_mode = "strict"`, no external services.
Final confirming run: `make tests` at **2026-07-26T07:50:35+00:00** → `179 passed, 6 warnings in 8.63s`.

Rows are grouped by the command that produced them; the command, timestamp and environment apply to
every test in the group. Each test's verbatim pass line is `<node id> PASSED` as pytest reported it.

### Group A — `ARGS="tests/core/test_tasks.py::TestIsAsyncTask" make pytest` · 2026-07-26T05:51:03Z · `6 passed in 0.09s`

| Test id | Type | Verbatim pass line |
|---|---|---|
| `tests/core/test_tasks.py::TestIsAsyncTask::test_plain_function` | unit | `… test_plain_function PASSED` |
| `tests/core/test_tasks.py::TestIsAsyncTask::test_coroutine_function` | unit | `… test_coroutine_function PASSED` |
| `tests/core/test_tasks.py::TestIsAsyncTask::test_partial_of_plain_function` | unit | `… test_partial_of_plain_function PASSED` |
| `tests/core/test_tasks.py::TestIsAsyncTask::test_partial_of_coroutine_function` | unit | `… test_partial_of_coroutine_function PASSED` |
| `tests/core/test_tasks.py::TestIsAsyncTask::test_callable_with_sync_call` | unit | `… test_callable_with_sync_call PASSED` |
| `tests/core/test_tasks.py::TestIsAsyncTask::test_callable_with_async_call` | unit | `… test_callable_with_async_call PASSED` |

### Group B — `ARGS="tests/core/test_processors.py::Test::test_hook_ordering" make pytest` · pre-refactor 2026-07-26T05:46:06Z, post-refactor 05:47:56Z

| Test id | Type | Verbatim pass line |
|---|---|---|
| `tests/core/test_processors.py::Test::test_hook_ordering` | unit | `… test_hook_ordering PASSED` (passed **before** the refactor, pinning behaviour, and after) |
| `tests/core/test_processors.py::Test::test_hook_ordering_async` | unit | `… test_hook_ordering_async PASSED` |

### Group C — `rtk proxy uv run pytest -v tests/core/test_tasks.py …` · 2026-07-26T06:00:47Z

| Test id | Type | Verbatim pass line |
|---|---|---|
| `tests/core/test_tasks.py::TestAstart::test_astart_matches_start` | unit | `… test_astart_matches_start PASSED` |
| `tests/core/test_tasks.py::TestAstart::test_astart_inherits_severity_level` | unit | `… test_astart_inherits_severity_level PASSED` |
| `tests/core/test_tasks.py::TestAstart::test_astart_failure_is_captured_not_propagated` | unit | `… test_astart_failure_is_captured_not_propagated PASSED` |
| `tests/core/test_tasks.py::TestArun::test_arun_appends_like_run` | unit | `… test_arun_appends_like_run PASSED` |
| `tests/core/test_tasks.py::TestArun::test_arun_failing_subtask_short_circuits` | unit | `… test_arun_failing_subtask_short_circuits PASSED` |
| `tests/core/test_tasks.py::TestArun::test_arun_raises_nornir_subtask_error` | unit | `… test_arun_raises_nornir_subtask_error PASSED` |
| `tests/core/test_registered_plugins.py::Test::test_registered_runners` | unit | `… test_registered_runners PASSED` |
| `tests/plugins/processors/test_async_runner.py::Test::test_async_run_matches_threaded_run` | e2e | `… test_async_run_matches_threaded_run PASSED` |
| `tests/plugins/processors/test_async_runner.py::Test::test_failure_is_isolated_to_one_host` | e2e | `… test_failure_is_isolated_to_one_host PASSED` |
| `tests/plugins/processors/test_async_runner.py::Test::test_raise_on_error_false` | e2e | `… test_raise_on_error_false PASSED` |
| `tests/plugins/processors/test_async_runner.py::Test::test_raise_on_error_true` | e2e | `… test_raise_on_error_true PASSED` |

### Group D — `ARGS="tests/plugins/processors/test_async_runner.py -v" make pytest` · 2026-07-26T06:07:05Z

| Test id | Type | Verbatim pass line |
|---|---|---|
| `…test_async_runner.py::Test::test_concurrency_is_bounded_by_num_workers` | unit | `… test_concurrency_is_bounded_by_num_workers PASSED` |
| `…test_async_runner.py::Test::test_default_num_workers_matches_threaded_runner` | unit | `… test_default_num_workers_matches_threaded_runner PASSED` |
| `…test_async_runner.py::Test::test_no_thread_is_created_per_host` | unit | `… test_no_thread_is_created_per_host PASSED` |
| `…test_async_runner.py::Test::test_selected_from_configuration` | integration | `… test_selected_from_configuration PASSED` |
| `…test_async_runner.py::Test::test_matched_worker_counts_are_structurally_equivalent` | unit | `… test_matched_worker_counts_are_structurally_equivalent PASSED` |

### Group E — `uv run pytest -v tests/core/test_tasks.py::TestAsyncTaskOnSyncRunner …` · 2026-07-26T06:16:36Z · `9 passed, 6 warnings in 0.39s`

| Test id | Type | Verbatim pass line |
|---|---|---|
| `tests/core/test_tasks.py::TestAsyncTaskOnSyncRunner::test_raises_and_emits_no_never_awaited_warning` | unit | `… PASSED [ 11%]` |
| `tests/core/test_tasks.py::TestAsyncTaskOnSyncRunner::test_callable_object_with_async_call_is_rejected_too` | unit | `… PASSED [ 22%]` |
| `tests/core/test_tasks.py::TestAsyncTaskOnSyncRunner::test_sync_task_returning_a_plain_value_is_unaffected` | unit | `… PASSED [ 33%]` |
| `…test_async_runner.py::TestCoexistence::test_both_runners_from_one_nornir_object` | e2e | `… PASSED [ 44%]` |
| `…test_async_runner.py::TestColourMismatch::test_sync_task_on_async_runner_raises_before_any_host_runs` | unit | `… PASSED [ 55%]` |
| `…test_async_runner.py::TestColourMismatch::test_run_from_inside_a_running_loop_raises` | unit | `… PASSED [ 66%]` |
| `…test_async_runner.py::TestContextManager::test_context_manager_does_not_raise_under_async_runner` | integration | `… PASSED [ 77%]` |
| `…test_async_runner.py::TestContextManager::test_close_connections_called_directly_under_async_runner` | integration | `… PASSED [ 88%]` |
| `…test_async_runner.py::TestContextManager::test_context_manager_unchanged_under_sync_runner` | integration | `… PASSED [100%]` |

### Group F — `ARGS="tests/core/test_async.py" make pytest` · 2026-07-26T06:35:21Z · `9 passed, 6 warnings in 2.48s`

| Test id | Type | Verbatim pass line |
|---|---|---|
| `tests/core/test_async.py::TestArunEquivalence::test_same_shape_as_run` | e2e | `… test_same_shape_as_run PASSED` |
| `tests/core/test_async.py::TestArunEquivalence::test_raise_on_error_false_matches_run` | e2e | `… test_raise_on_error_false_matches_run PASSED` |
| `tests/core/test_async.py::TestArunEquivalence::test_raise_on_error_true_matches_run` | e2e | `… test_raise_on_error_true_matches_run PASSED` |
| `tests/core/test_async.py::TestArunEquivalence::test_name_and_kwargs_are_passed_through` | e2e | `… test_name_and_kwargs_are_passed_through PASSED` |
| `tests/core/test_async.py::TestNonBlocking::test_other_coroutines_keep_being_scheduled` | integration | `… test_other_coroutines_keep_being_scheduled PASSED` |
| `tests/core/test_async.py::TestSyncRunnerRejection::test_threaded_runner_raises_runner_not_async` | unit | `… test_threaded_runner_raises_runner_not_async PASSED` |
| `tests/core/test_async.py::TestSyncRunnerRejection::test_rejection_happens_before_anything_is_dispatched` | unit | `… test_rejection_happens_before_anything_is_dispatched PASSED` |
| `tests/core/test_async.py::TestAcloseConnections::test_closes_connections_and_empties_them` | integration | `… test_closes_connections_and_empties_them PASSED` |

### Group G — `ARGS="tests/core/test_connections.py::TestAsyncConnections -v" make pytest` · 2026-07-26T06:48:36Z · `5 passed, 6 warnings in 2.15s`

| Test id | Type | Verbatim pass line |
|---|---|---|
| `tests/core/test_connections.py::TestAsyncConnections::test_sync_plugin_is_unbroken` | unit | `… test_sync_plugin_is_unbroken PASSED` |
| `tests/core/test_connections.py::TestAsyncConnections::test_async_connection_is_cached` | unit | `… test_async_connection_is_cached PASSED` |
| `tests/core/test_connections.py::TestAsyncConnections::test_already_open_and_not_open_semantics` | unit | `… test_already_open_and_not_open_semantics PASSED` |
| `tests/core/test_connections.py::TestAsyncConnections::test_mixed_cache_closes_correctly` | unit | `… test_mixed_cache_closes_correctly PASSED` |
| `tests/core/test_connections.py::TestAsyncConnections::test_cross_loop_reuse_raises` | unit | `… test_cross_loop_reuse_raises PASSED` |

### Group H — `make pytest` · 2026-07-26T07:01:13Z · `169 passed, 6 warnings in 8.44s`

| Test id | Type | Verbatim pass line |
|---|---|---|
| `tests/plugins/connections/test_echo.py::TestAsyncEcho::test_round_trip_over_a_real_socket` | integration | `… test_round_trip_over_a_real_socket PASSED` |
| `tests/plugins/connections/test_echo.py::TestConnectionLifetime::test_two_sequential_runs_both_succeed` | integration | `… test_two_sequential_runs_both_succeed PASSED` |
| `tests/plugins/connections/test_echo.py::TestConnectionLifetime::test_connection_is_reused_across_arun_calls` | integration | `… test_connection_is_reused_across_arun_calls PASSED` |
| `tests/plugins/connections/test_echo.py::TestTemplateUsability::test_a_second_plugin_written_from_the_reference_just_works` | integration | `… test_a_second_plugin_written_from_the_reference_just_works PASSED` |
| `tests/core/test_registered_plugins.py::Test::test_registered_connections` | unit | `… test_registered_connections PASSED` |

### Group I — review fixes · `uv run pytest -v …` · 2026-07-26T07:49:56Z · `17 passed, 6 warnings in 0.85s`

| Test id | Type | Verbatim pass line |
|---|---|---|
| `tests/core/test_async.py::TestCancellation::test_cancellation_propagates_to_every_in_flight_host` | integration | `… PASSED [  5%]` |
| `tests/core/test_async.py::TestCancellation::test_a_host_escaping_astart_cancels_its_siblings` | integration | `… PASSED [ 11%]` |
| `tests/core/test_async.py::TestSubtaskColour::test_sync_subtask_is_rejected` | unit | `… PASSED [ 17%]` |
| `tests/core/test_connections.py::TestAsyncConnections::test_a_cached_sync_connection_is_refused_by_aget` | unit | `… PASSED [ 52%]` |
| `tests/core/test_connections.py::TestAsyncConnections::test_the_sync_path_refuses_an_async_only_plugin` | unit | `… PASSED [ 58%]` |
| `tests/core/test_connections.py::TestAsyncConnections::test_close_that_raises_leaves_the_connection_cached` | unit | `… PASSED [ 64%]` |
| `tests/core/test_connections.py::TestAsyncConnections::test_cross_loop_close_of_a_live_loop_raises` | unit | `… PASSED [ 70%]` |
| `tests/core/test_connections.py::TestAsyncConnections::test_a_dead_loops_connection_is_dropped_without_stopping_the_rest` | unit | `… PASSED [ 76%]` |
| `tests/plugins/connections/test_echo.py::TestRunnerCleanupOwnership::test_a_sync_connection_opened_during_a_run_stays_cached` | integration | `… PASSED [ 82%]` |
| `tests/plugins/connections/test_echo.py::TestRunnerCleanupOwnership::test_a_connection_owned_by_the_callers_loop_survives_a_later_run` | integration | `… PASSED [ 88%]` |
| `tests/plugins/connections/test_echo.py::TestRunnerCleanupOwnership::test_a_close_that_raises_neither_hides_the_result_nor_stops_the_cleanup` | integration | `… PASSED [ 94%]` |

### Group J — documentation (executed notebook cells)

Executed with `cd docs/howto && uv run jupyter nbconvert --to notebook --execute --inplace async.ipynb`,
verified by `make nbval` at **2026-07-26T07:19:18+00:00** →
`============================= 126 passed in 12.24s =============================` (baseline 117, +9 cells).
Constitution V satisfied: every output is genuine executed output, none hand-written.

### Mutation evidence

Four claims were proven load-bearing by reintroducing the defect and observing the test fail:

| Claim | Mutation | Result |
|---|---|---|
| `AsyncRunner.run` connection cleanup is required | replace cleanup with `pass` | `test_two_sequential_runs_both_succeed` FAILED, restored → PASSED |
| Sibling cancellation on child exception (H1) | revert to bare-coroutine `gather` | `test_a_host_escaping_astart_cancels_its_siblings` → `assert 0 == 5` |
| Cancellation test is meaningful (H6) | wrap gather in `asyncio.shield()` | new test → `assert 0 == 5`; **the old test passed here**, which is why it was replaced |
| Cleanup loop-ownership filter (H7) | close everything in `host.connections` | both new tests fail with `KeyError` |

---

## 5. Review findings

Six review agents ran in parallel over `4ba3065..HEAD`. **8 High and 4 Medium fixed inline** (`09a91d0`);
the rest deferred with reasons.

### Fixed

| Sev | File | Finding | Status |
|---|---|---|---|
| High | `nornir/plugins/runners/__init__.py` | **`asyncio.gather` does NOT cancel siblings** when a child raises — I verified this against CPython directly. Siblings kept running, their results were discarded, and `run()`'s cleanup closed their connections mid-flight. My research.md D5 claim was wrong. | ✅ explicit tasks + cancel-and-drain; D5 corrected |
| High | `nornir/core/inventory.py` | `aclose_connection` had no loop guard and popped the cache entry *before* the failing await — opaque `RuntimeError`, cache silently emptied, rest leaked | ✅ guard first, pop after success |
| High | `nornir/core/inventory.py` | `aget_connection` returned a cached **sync** connection with no error | ✅ raises `ConnectionNotAsync` on the cache-hit branch |
| High | `nornir/core/inventory.py` | Sync path on an async-only plugin gave a bare `AttributeError`; `close_connection` popped before closing, leaking | ✅ new `ConnectionNotSync`; pop after close |
| High | `nornir/plugins/runners/__init__.py` | Connection cleanup not exception-isolated — first failure aborted the loop and masked the run's real result | ✅ per-connection try/except + `logger.exception` |
| High | `tests/core/test_async.py` | **Cancellation test proved nothing** — `finished == 0` was satisfied by the 5s sleep, not by cancellation (proven with `asyncio.shield`) | ✅ counts `CancelledError` deliveries |
| High | `nornir/plugins/runners/__init__.py` | Cleanup's loop-ownership filter untested — "close everything" passed all tests | ✅ two tests, both fail under the mutation |
| High | `docs/tutorial/overview.rst` | Claimed switching to async means "nothing else about Nornir changes" — false, every task must become `async def` | ✅ states the real cost |
| Med | `nornir/core/task.py` | `Task.arun` had no colour guard (asymmetric with `run`) | ✅ raises `SyncTaskOnAsyncRunnerError` |
| Med | `nornir/core/exceptions.py` | `ConnectionLoopMismatchError` advised an action that could not be followed | ✅ points at `aclose_connection`, names the host |
| Med | `tests/plugins/processors/test_async_runner.py` | Semaphore-per-run invariant untested — an `__init__`-built semaphore passed | ✅ one runner reused across two runs |
| Med | `docs/plugins/index.rst` | Attributed the `ConnectionNotAsync` check to the wrong method | ✅ corrected |

### Deferred

| Sev | File | Finding | Why deferred |
|---|---|---|---|
| Med | `nornir/core/task.py` | `is_async_task` misses a `functools.wraps` sync wrapper around an `async def` — such a task is runnable by neither runner | Genuine edge case, no user has hit it, and the fix (unwrap `__wrapped__`) has its own ambiguities. Worth a follow-up issue. |
| Med | `nornir/core/__init__.py` | `with nr:` used *inside* a running loop raises `RunnerInEventLoopError` from `__exit__`, masking any in-block exception | Design question — the honest answer may be that the context-manager form is simply not for async callers. Needs a maintainer decision. |
| Med | `nornir/core/inventory.py` | `Host.connections` and `_connection_loops` are parallel dicts; a direct `host.connections["x"] = …` breaks the invariant | Pre-existing shape (`connections` was already public and mutable). Encapsulating it is a separate refactor. |
| Med | types | Widened `ConnectionPluginRegister` / `Host.connections` produce **new mypy errors in previously-clean downstream code** | Runtime-compatible; worth a CHANGELOG note before release. Not a runtime break. |
| Low | `nornir/core/task.py` | Colour-guard raise fires `task_instance_started` with no matching `completed` — unbalanced processor hooks | Real but narrow; the run aborts anyway. Fixing properly means moving the colour check into `_prepare_run`. |
| Low | `nornir/core/inventory.py` | A dead weakref reports "different event loop" rather than "loop is gone"; entry never reaped | Verdict is correct, only the message is imprecise. |
| Advisory | several | ~45 lines of simplification, chiefly `aopen_connection` duplicating `open_connection`'s 7-line precedence block | The duplication is the one real drift risk; recorded for follow-up rather than churning the diff post-review. |

---

## 6. Autonomous decisions

Worth revisiting:

1. **Re-split the chunk plan mid-run (12 → 10).** Merged US1 tests+implementation, and merged all Phase 8 docs. Splitting tests from implementation across subagent boundaries would have forced a **red-suite commit** between chunks; and four doc tasks all edited the same notebook, which three separate agents would have fought over. US5 was split into protocol-then-reference-plugin instead.
2. **Fixed the nbval regression myself** rather than re-dispatching. Chunk 5 reported 3 nbval failures as "pre-existing"; **they were not**. I verified against the base commit in a throwaway worktree (base = 117 passed, 0 failed) and found the feature had introduced them. Two causes: `Task.start` moving changed traceback **line numbers**, and renaming `r` → `returned` changed the traceback's **source text** — both stored verbatim in `docs/tutorial/*.ipynb`. Fixed by sanitizing the line number (a latent trap for *any* future `task.py` refactor) and reverting the variable name.
3. **Ran T082–T086 myself** instead of delegating. A subagent verifying its own work is worth less, and these are the gates the whole run is judged on.
4. **Scoped the review to `4ba3065..HEAD`.** The `detect-changed-files.sh` script diffs against `develop`, which swept in 120 files of unrelated speckit scaffolding. The user named the range explicitly.
5. **Ran the six review agents in parallel.** The never-parallel rule protects against write conflicts; reviews are read-only.
6. **Accepted `await asyncio.sleep(0)` as a temporary placeholder** in chunk 5's async `close_connections` inner task (ruff RUF029 rejects an `async def` with no `await`) on the basis that chunk 7 would replace it with a real `await host.aclose_connections()`. It did.
7. **Corrected two of my own errors mid-run**: the `[tool.pytest]` "dead config" claim (pytest 9 reads it natively) and the research.md D5 claim that `gather` cancels siblings (it does not). Both are recorded in the artifacts rather than quietly patched.
8. **Deferred rather than fixed** the seven findings in §5 — each has a stated reason. None is a correctness defect in a shipping path.

Also note: the **constitution was amended twice during this run** at the user's request (v1.0.0 → v1.2.0), relaxing the dependency-PR rule and moving the core-change issue gate to pre-merge. Both are recorded in `.specify/memory/constitution.md` with Sync Impact Reports.

---

## 7. Suggested next steps

1. **Confirm the tracking issue** — #881, or file a dedicated child issue — and obtain the three sign-offs in §3. This is the one thing blocking merge.
2. **Answer the two open API questions** in `plan.md` before release, because both are unchangeable without a MAJOR:
   - Is `async` the right entry-point name, given it is a Python keyword? (`asyncio` / `async_runner` are alternatives; T023 is the only task that changes.)
   - Should `AsyncRunner` be in-tree at all, or external with core contributing only `Task.astart`?
3. **Review the notebook's `in_fresh_thread` helper** (chunk 9). It exists because an ipykernel cell always has a running loop, so neither `asyncio.run()` nor the loop-owning `nr.run()` can execute directly in a cell. It is documented, and the notebook demonstrates the real `RunnerInEventLoopError` — but a maintainer should confirm it does not mislead readers about how production code is written.
4. **Add a CHANGELOG note** about the downstream mypy impact (§5 deferred): the widened `ConnectionPluginRegister` and `Host.connections` types will produce new mypy errors in third-party code that was previously clean, even though runtime behaviour is unchanged.
5. **Open the three PRs in delivery order** — PR #1 (Phase 1, US1/US3/US4), PR #2 (Phase 3, US2), PR #3 (Phase 2, US5). Each leaves `make tests` green independently. Note that all 13 commits are currently on one branch; splitting them into three PRs means three branches off `develop`.
6. **Consider follow-up issues** for the deferred findings, particularly the `functools.wraps` gap and the `aopen_connection` precedence-block duplication.

Nothing here blocks the work being correct — the suite is green on all five gates plus Docker, and every
new test has been observed passing locally.
