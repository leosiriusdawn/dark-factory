# Capability manifest: unified dashboard rate graph (`RateCard`)

PRD: `plans/dashboard-unified-rate-card-prd.md`. Machine-readable twin: `plans/dashboard-unified-rate-card-prd.capability-manifest.yaml`, which is the home of the capability list, its verdicts and its delivered checks. This file explains them. Decomposed 2026-12-18 against main `4dd39ac792`; every `grep:` pointer below resolves there.

Signal leaf: ω.

No binding failed. Upstream producers outside this batch are named by task: 14518 (the merge-queue 6h trailing tier, done), the S22 dashboard-reader and test-conversion tasks (`plans/review-all-s22-dashboard-readers-and-aggregation-prd.md`), and leaves of the paired PRD `plans/dashboard-tasks-pin-queue-overhaul-prd.md` (PRD 2), wired as real dependencies.

## α — pure rate-series builder
- `rate_series.py` (`build_rate_series`, `rate_series_datum`, `validate_rate_series`) and `rate_window.py` (the UTC grid and window ladder) are built here.
- The ladder and alignment it replaces are `grep:dashboard/src/dashboard/data/merge_queue.py::TRAILING_WINDOW_LADDER` and `grep:dashboard/src/dashboard/data/merge_queue.py::_align_bucket`; 14518 added the 6h tier there and is done.
- The envelope it wraps into is `grep:dashboard/src/dashboard/data/datum.py::Datum`, validated by `grep:dashboard/src/dashboard/data/datum.py::validate_datum`.

## β — shared frontend rate modules and `RateCard`
- `rate_axis.js`, `rate_bars.js`, `rate_card.jsx`, `instantMarks` and `useSharedPersistedState` are built here.
- The chart primitives it shares are in `grep:dashboard/src/dashboard/static/redux/charts.jsx` (`PLOT_PAD`, `Markers`) and `grep:dashboard/src/dashboard/static/redux/chart_marks.js`; the persisted-preference policy it extends is `grep:dashboard/src/dashboard/static/redux/persisted_state.js`.
- Script registration is checked by `grep:dashboard/tests/js/classic_script_scope.test.mjs` and `grep:dashboard/tests/test_index_html.py::_MODULE_EDGES`.
- `?v=` stamp removal and the source-text helper deletion come from S22 ξ2 (9874) and π8 (9889), upstream.

## γ — Merge Queue throughput
- The builder is α's and `RateCard` is β's, both upstream.
- The landing instants come from `grep:shared/src/shared/quality_series/landings.py::recorded_landing_instants`; the wire shaper adopted is `grep:dashboard/src/dashboard/data/redux_api.py::_shape_landing_rate`.
- Retiring `TRAILING_WINDOW_LADDER` from `merge_queue.py` is this leaf's own change.
- `payload_budgets.json` and `_payload_fleet.py` are serialized behind PRD 2 γ.

## δ — Costs spend rate
- The cost store is `grep:shared/src/shared/cost_store.py::CostStore`; the trend reader replaced is `grep:dashboard/src/dashboard/data/costs.py::get_cost_trend`.
- The `spend_rate` wire key is built here, after S22 ι (9853) and ν (9868), upstream.

## ε — Burndown velocity and Orchestrators closed/day
- The series reader is `grep:dashboard/src/dashboard/data/burndown.py::get_burndown_series`; the retention cadence `sample_cadence` encodes is `grep:dashboard/src/dashboard/data/retention.py::apply_retention`.
- The window echo it honours is `grep:dashboard/src/dashboard/api/burndown.py::_BURNDOWN_WINDOWS`, served by `grep:dashboard/src/dashboard/api/burndown.py::api_burndown`.
- `backlog_delta_rate` and the retirement of `deriveVelocitySeries` from `tabs.jsx` are built here; `burndown.py` is serialized behind PRD 2 γ.

## ζ — Memory reads/writes and Overview activity
- The hourly reader is `grep:dashboard/src/dashboard/data/write_journal.py::get_memory_ops`; S22 γ1 (9791) and ε (9818) reshape its reads first, upstream.
- The 31-hour query and the `last_complete_hour` headline are built here.

## η — Escalation Analytics
- The workflow block it reshapes is `grep:dashboard/src/dashboard/data/escalation_analytics.py::_workflow_block`, served by `grep:dashboard/src/dashboard/api/escalations.py::api_escalation_analytics`.
- Done-task instants come from `grep:shared/src/shared/runs_read/task_results.py::task_results_in_window`.
- `by_window`, `churn_rate`, `esc_per_done_rate` and `origin_rate` are built here.

## ω — integration gate
- The boundary suite (`dashboard/tests/test_rate_card_boundary.py`, `dashboard/tests/boundary_js/rate_card.test.mjs`) is built here and drives every surface the earlier leaves adopted.
- Test substrate: `grep:dashboard/tests/js/dom_harness.mjs`, `grep:shared/src/shared/runs_read/fixture.py::write_runs_db_fixture`.
