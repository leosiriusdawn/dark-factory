# Capability manifest: tool-surface slimming

PRD: `plans/tool-surface-slimming-prd.md`. Machine-readable twin: `plans/tool-surface-slimming-prd.capability-manifest.yaml`, which is the home of the capability list, its verdicts and its delivered checks. This file explains them. Decomposed 2026-12-15 against main `eed179e2f2`.

Signal leaf: θ.

## α — report script and baseline
- The transcript layout it reads is on main: `grep:shared/src/shared/transcript_archive.py::durable_archive_path`, plus `~/.claude/projects` for interactive sessions.
- The script and the committed baseline are built here.

## β — built-in choke point
- The consumer is `grep:orchestrator/src/orchestrator/agents/invoke.py::invoke_agent`. The spawn paths it fixes are `grep:orchestrator/src/orchestrator/harness.py::_WATCHER_DISALLOWED_TOOLS` and `grep:orchestrator/src/orchestrator/dry_run_unblock.py::_DISALLOWED_TOOLS`.
- The watcher's `Task` grant is in `grep:orchestrator/src/orchestrator/harness.py::_WATCHER_ALLOWED_TOOLS`.
- The no-tool judge shape exists: `grep:shared/src/shared/cli_invoke.py::build_claude_argv` turns a schema plus a `'*'` deny into `--tools ''`. The role it applies to is `grep:orchestrator/src/orchestrator/agents/resettled_adjudicator.py::RESETTLED_ADJUDICATOR`.
- Signal basis: median eager tool text per session is 50.0k chars for the investigator and 49.3k for the watcher. Without the six denied tools it would have been 12.2k and 11.5k.

## γ — per-role lists
- Both server factories exist and can be built in-process: `grep:fused-memory/src/fused_memory/server/tools.py::create_mcp_server` and `grep:escalation/src/escalation/server.py::create_server`.
- The consumer of the derived deny is `grep:orchestrator/src/orchestrator/agents/roles.py::AgentRole`.
- The catalogue and `OPERATOR_ONLY` are built here.

## δ — seats
- Verified by probe at decompose (PRD §7): `disallowedTools` in an agent definition's frontmatter removes the built-ins, the skill listing and Workflow's inflated text. A server-wide rule removes that server's tools.
- Seat files: `grep:skills/team/agents/team-high.md` and its four siblings. Playwright is in `grep:.mcp.json` today.

## ε — fused-memory descriptions
- The FastMCP flavour (`mcp.server.fastmcp`) takes `description=` on its tool decorator. Tools are registered in `grep:fused-memory/src/fused_memory/server/tools.py::create_mcp_server`, and the instructions are `grep:fused-memory/src/fused_memory/server/tools.py::FUSED_MEMORY_INSTRUCTIONS`.
- The ratchet helper is built here.
- Size targets come from the slimming drafts in the study (add_memory about 5.2k, get_statuses about 1.9k), with margin.

## ζ — escalation descriptions
- `fastmcp` takes `description=`. Tools are registered in `grep:escalation/src/escalation/server.py::create_server`, and the instructions are `grep:escalation/src/escalation/server_instructions.py::ESCALATION_SERVER_INSTRUCTIONS`.
- It reuses ε's ratchet helper (producer ε, upstream).

## η — recon stages
- `grep:fused-memory/src/fused_memory/reconciliation/cli_stage_runner.py::DISALLOW_BUILTIN` composes from β's shared constant (producer β, upstream).
- The MCP config is built in `grep:fused-memory/src/fused_memory/reconciliation/stages/base.py::BaseStage._build_mcp_config`.
- Evidence that recon never calls these tools (12-01..12-15): Read and Grep 0 calls in 3,538 stage sessions; Glob 1 call in Stage 1, 0 in integrity, 5 in task-sync.

## θ — gate
- Depends on α to η. Writes `plans/tool-surface-slimming-2026-12-15/gate-result.md`.
