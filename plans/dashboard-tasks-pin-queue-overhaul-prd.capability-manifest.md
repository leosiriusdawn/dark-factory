# Capability manifest: Tasks & Pin Queue overhaul

PRD: `plans/dashboard-tasks-pin-queue-overhaul-prd.md`. Machine-readable twin: `plans/dashboard-tasks-pin-queue-overhaul-prd.capability-manifest.yaml`, which is the home of the capability list, its verdicts and its delivered checks. This file explains them. Decomposed 2026-12-18 against main `4dd39ac792`; every `grep:` pointer below resolves there.

Signal leaf: ω.

No binding failed. Upstream producers outside this batch are named by task and wired as real dependencies: 9939 (priority-at-later-gates θ1, sole owner of `SchedulerStateSnapshot.pin_orders`), 14137 (tool-surface slimming, creates `shared/src/shared/mcp_tool_catalogue.py`), the S22 dashboard tasks, and leaves of the paired PRD `plans/dashboard-unified-rate-card-prd.md` (PRD 1: α builds `rate_series.py`, β builds `RateCard`, ω precedes this PRD's ω).

## α1 — pin vocabulary, journal, sync and single-emitter cutover
- `shared/src/shared/pin_vocab.py` and `shared/src/shared/runs_read/pin_history.py` are built here.
- The writers that gain journal rows are on `grep:orchestrator/src/orchestrator/overrides.py::OverrideStore` (`grep:orchestrator/src/orchestrator/overrides.py::OverrideStore.pin_main_health_fix`, `grep:orchestrator/src/orchestrator/overrides.py::OverrideStore.clear_terminal`) and in `grep:fused-memory/src/fused_memory/server/tools.py`, whose pin tools are closures inside `create_mcp_server`.
- The sync runs from `grep:orchestrator/src/orchestrator/scheduler.py::Scheduler.acquire_next`; the diff branches it retires are in `grep:orchestrator/src/orchestrator/scheduler.py::Scheduler._emit_override_diff_events`.
- The new event types extend `grep:shared/src/shared/run_events.py::EventType`; the dedup index follows `grep:orchestrator/src/orchestrator/event_store.py::MergeFinalizedKey` and is written through `grep:orchestrator/src/orchestrator/event_store.py::EventStore.emit`.
- The overrides DB path is `grep:shared/src/shared/project_layout.py::scheduler_overrides_db`.

## α2 — PRD attribution core
- `shared/src/shared/prd_attribution_core.py` is built here, extracted from `grep:dashboard/src/dashboard/data/prd_attribution.py::attribute`.

## γ — Pinned Burndown sampler and `GET /pin-queue`
- The sampler extended is `grep:dashboard/src/dashboard/data/burndown.py::collect_snapshot`, its migration `grep:dashboard/src/dashboard/data/burndown.py::ensure_snapshot_columns`.
- `PIN_THROUGHPUT` calls PRD 1 α's builder (upstream); completions come from `grep:shared/src/shared/runs_read/task_results.py::task_results_in_window`.
- Task and lock reads: `grep:dashboard/src/dashboard/data/task_snapshot.py::acquire_snapshot`, `grep:dashboard/src/dashboard/data/task_lookup.py::lookup_tasks`, `grep:dashboard/src/dashboard/data/tasks.py::fetch_external_statuses`, `grep:dashboard/src/dashboard/data/lock_contention.py::key_holders_in`, `grep:dashboard/src/dashboard/data/scheduler.py::acquire_scheduler_state`.
- The project lookup is `grep:dashboard/src/dashboard/project_labels.py::ProjectLabels.root_for`.
- `dashboard/src/dashboard/data/pin_queue.py`, `dashboard/src/dashboard/api/pin_queue.py` and the four nullable columns are built here.

## β — atomic `mutate_pin_queue` and `POST /pin-queue/change`
- `fused-memory/src/fused_memory/server/pin_queue_mutations.py` and the tool are built here.
- The budget table it joins is `grep:fused-memory/tests/test_fused_memory_tool_description_budget.py::FUSED_MEMORY_BUDGET`, checked by `grep:shared/src/shared/tool_description_budget.py::budget_breaches`.
- `OPERATOR_ONLY` comes from 14137, upstream.

## δ — pure Mode A modules
- The seven `pin_*.js` modules are built here; `topologicalStrategy` wraps `grep:dashboard/src/dashboard/static/redux/graph_layout.js`.
- `index.html` and the script-scope tests follow PRD 1 β, upstream.

## ε0 — extraction from `tab_tasks.jsx`
- `task_node.jsx`, `task_graph.jsx` and `task_detail.jsx` are built here from `grep:dashboard/src/dashboard/static/redux/tab_tasks.jsx`.

## ε1 — `Pinned` lens, canvas, flow cards, lens-aware polling
- `pin_lanes.jsx`, `pin_controls.jsx`, `pin_flow_cards.jsx`, `ON_DEMAND_KEYS.pinQueue` and `df.tasksLens` are built here, extending `grep:dashboard/src/dashboard/static/redux/data.js` and `grep:dashboard/src/dashboard/static/redux/poll_scope.js`.
- `RateCard` is PRD 1 β's, the endpoint is γ's, both upstream.

## ε2 — Scheduler pill wall retired
- `ActivePinsStrip` is removed from `grep:dashboard/src/dashboard/static/redux/tab_scheduler.jsx`; `PinsSummaryLine` and `override_actions.jsx` are built here.
- The handoff generalises `navigate` in `grep:dashboard/src/dashboard/static/redux/app.jsx`.

## ζ — entity inspector and drawer controls
- `pin_inspector.jsx` is built here; its writes go through β's `POST /pin-queue/change`, upstream.

## ω — integration gate
- The boundary suite (`dashboard/tests/test_pin_queue_boundary.py`, `dashboard/tests/boundary_js/pin_queue.test.mjs`) is built here.
- Test substrate: `grep:dashboard/tests/js/dom_harness.mjs`, `grep:shared/src/shared/runs_read/fixture.py::write_runs_db_fixture`. S22 ω (9903) supplies the SQL-encapsulation guard it co-runs, upstream.
