# Write triage shadow trial · capability manifest

[PRD](write-triage-shadow-prd.md) · main d4f9c89523 · 18 December 2026

κ delivers conditional commissioning. The runtime report records whether deployment earned expansion. The sidecar owns verdicts and mechanical checks. Each check witnesses the named interface or test. The integration gate exercises behavior.

## α · Check an ordinary amendment against its final parent

Strict candidate emits keep, standalone or standalone with preview and typed timing. Consumer — γ shadow observer and θ live writer.

Prerequisites — PRD landing.

- existing-wiring — `grep:fused-memory/src/fused_memory/server/write_triage_judge.py::_call_openai_responses` `grep:fused-memory/src/fused_memory/server/write_triage.py::_guard_attach` The judge calls Responses and the guard checks canonical_id separately from source.
- guarded-decision — built here by α in fused-memory/src/fused_memory/server/triage_candidate.py
- limits-and-fallback — built here by α in fused-memory/tests/test_triage_candidate.py

## β · Persist rollout epochs and reconcile observations after a crash

Epoch, join and queue recover without duplicate observations or sensitive logs. Consumer — γ observation and η controller.

Prerequisites — PRD landing.

- existing-wiring — `grep:fused-memory/src/fused_memory/server/main.py::run_server` `grep:fused-memory/src/fused_memory/services/write_journal.py::WriteJournal.log_mem0_intent` Service startup opens the existing stores. The journal records intents. Neither owns rollout authority today.
- durable-state — built here by β in fused-memory/src/fused_memory/services/triage_store.py
- recovery — built here by β in fused-memory/tests/test_triage_store.py

## γ · Correlate shadow decisions with durable writes and baseline costs

Replay and retry produce one settled trial with measured original usage and actual ids. Consumer — ε exact joins and θ serving path.

Prerequisites — α, β.

- existing-wiring — `grep:fused-memory/src/fused_memory/server/tools.py::create_mcp_server` `grep:fused-memory/src/fused_memory/services/memory_service.py::MemoryService._write_mem0_leg` MCP derives write_key, enters replay and invokes triage_write. The service logs the Mem0 intent before the backend call.
- observer — built here by γ in fused-memory/src/fused_memory/server/triage_observer.py
- handler-hook — built here by γ in fused-memory/src/fused_memory/server/tools.py
- replay-once — built here by γ in fused-memory/tests/test_triage_replay.py

## δ · Show authorized related notes without grouping standalone hits

A direct match stays direct and an authorized earlier read shows one labelled preview. Consumer — MCP reads, δ2 dispatch and ε projection.

Prerequisites — γ.

- existing-wiring — `grep:fused-memory/src/fused_memory/server/tools.py::create_mcp_server` `grep:fused-memory/src/fused_memory/server/grouped_read.py::group_search_results` Search groups hits and exact reads use group_memory_document. Metadata reads have a separate raw response path.
- bounded-decoration — built here by δ in fused-memory/src/fused_memory/server/related_notes.py
- server-ownership — built here by δ in fused-memory/src/fused_memory/memory_metadata.py
- rank-preserved — built here by δ in fused-memory/tests/test_related_notes.py

## δ2 · Render related notes in dispatched context and task hints

The final dispatch and hint text carries the warning once with its origin intact. Consumer — Dispatched agents, ε audits and κ commissioning.

Prerequisites — δ.

- existing-wiring — `grep:orchestrator/src/orchestrator/agents/memory_recall.py::render_results` The dispatch renderer consumes grouped child bullets. It needs an explicit related_notes path.
- briefing-wire — built here by δ2 in orchestrator/src/orchestrator/agents/memory_recall.py
- dispatch-evidence — built here by δ2 in orchestrator/tests/test_related_note_briefing.py

## ε · Audit paired sweep records, reader harm and briefing clutter

Scheduled audit exposes exact sweep matches, both blind verdicts and actual rendered evidence. Consumer — ζ scorer and η scheduler.

Prerequisites — δ2.

- existing-wiring — `grep:fused-memory/src/fused_memory/maintenance/link_heal_sweep.py::run_sweep` `grep:fused-memory/src/fused_memory/maintenance/link_adjudicator.py::configured_adjudicator` `grep:fused-memory/calibration/write_triage_rater_brief_v2.md` Nightly planning writes examinations via the ledger. The calibrated brief supplies the separate conflict and loss questions.
- paired-sweep — built here by ε in fused-memory/src/fused_memory/maintenance/triage_sweep_evidence.py
- audit-runner — built here by ε in fused-memory/scripts/triage_audit.py
- blind-review — built here by ε in fused-memory/tests/test_triage_audit.py

## ζ · Compute frozen shadow decisions and cumulative rollout health

Frozen cohorts produce reproducible gate values and typed rejection reasons. Consumer — η transition authority and operator reports.

Prerequisites — ε.

- existing-wiring — `grep:fused-memory/src/fused_memory/maintenance/link_heal.py::verdict_outcome` The repair outcome table consumes the same membership vocabulary. No historical rollout gate is assumed.
- decision-policy — built here by ζ in fused-memory/src/fused_memory/maintenance/triage_gates.py
- historical-replay — built here by ζ in fused-memory/tests/test_triage_gates.py
- paired-bounds — built here by ζ in fused-memory/src/fused_memory/maintenance/triage_statistics.py

## η · Supervise the trial and give operators durable status and stop controls

Status, alert, stop and supervised evaluation survive service restart. Consumer — θ writer and operators.

Prerequisites — ζ.

- existing-wiring — `grep:fused-memory/src/fused_memory/server/main.py::run_server` `grep:scripts/orchestrator-watchdog.py::_cli` `grep:fused-memory/src/fused_memory/config/reload.py::apply_reload` Startup owns background work and the watchdog drives deployment checks. Restart-only settings must resist reload.
- controller — built here by η in fused-memory/src/fused_memory/server/triage_controller.py
- startup — built here by η in fused-memory/src/fused_memory/server/main.py
- independent-watch — built here by η in scripts/orchestrator-watchdog.py
- operator-control — built here by η in fused-memory/scripts/triage_rollout.py

## θ · Apply one authorized filing decision at the live write boundary

Real handlers obey the epoch, preserve disabled behavior and apply one authorized intent. Consumer — MCP callers and ι boundary suite.

Prerequisites — η.

- existing-wiring — `grep:fused-memory/src/fused_memory/server/tools.py::create_mcp_server` `grep:fused-memory/src/fused_memory/services/memory_service.py::MemoryService.add_memory` The handler reaches a journaled service add. No second write path is required.
- live-coordinator — built here by θ in fused-memory/src/fused_memory/server/triage_writer.py
- live-hook — built here by θ in fused-memory/src/fused_memory/server/tools.py
- stop-race — built here by θ in fused-memory/tests/test_triage_stop_race.py

## ι · Prove the full shadow to canary sequence and safe stops end to end

The end-to-end boundary matrix proves promotion and every safe-stop path. Consumer — κ release gate.

Prerequisites — θ.

- existing-wiring — `grep:fused-memory/src/fused_memory/server/main.py::run_server` `grep:orchestrator/src/orchestrator/agents/memory_recall.py::render_results` Existing process and dispatch entry points anchor both ends of the integration proof.
- full-sequence — built here by ι in fused-memory/tests/test_triage_rollout_integration.py
- abort-sequence — built here by ι in fused-memory/tests/test_triage_rollout_integration.py
- gate-runner — built here by ι in scripts/check-triage-rollout.py

## κ · Commission baseline measurement after recalibration and integration proof

A watched release starts baseline or shows operators the commissioning fault. Consumer — Operator status and conditional rollout.

Prerequisites — ι, 6807.

- existing-wiring — `grep:scripts/orchestrator-watchdog.py::FM_WATCHED_PATHS` `grep:scripts/orchestrator-watchdog.py::fused_memory_staleness_pass` `grep:plans/local-embedder-cutover-prd.md` Watched source changes trigger the normal staleness deployment path. Task 6807 supplies effective bands.
- watched-release — built here by κ in fused-memory/src/fused_memory/server/triage_release.py
- matching-config — built here by κ in fused-memory/config/config.yaml
- commissioning-test — built here by κ in fused-memory/tests/test_triage_commission.py
