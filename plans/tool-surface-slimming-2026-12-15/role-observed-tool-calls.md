# Observed tool use by dispatched role, 2026-12-01 to 12-15

Source: the 12-15 tool-surface waste study extract (`~/.cache/df-mcp-tool-waste-2026-12-15/sessions_typed.jsonl`, all nine projects, top-level sessions only). Each cell is the number of sessions of that role that called the tool at least once. Role names are the study classifier's; the leaf maps them to `AgentRole` names. A tool absent from a role's table was not called by any session of that role in the window.

## implementer (2719 sessions)

Built-ins called: `Bash` 2705, `ToolSearch` 2251, `Edit` 1802, `Read` 1702, `Write` 866, `Grep` 507, `TaskStop` 231, `Agent` 3, `Mark step done` 1, `Monitor` 1, `Skill` 1, `WebFetch` 1, `bash` 1, `mark_step_done` 1

MCP tools called: `mcp__plan-tools__mark_step_done` 1608, `mcp__fused-memory__add_memory` 1180, `mcp__plan-tools__record_step_deviation` 950, `mcp__fused-memory__search` 698, `mcp__fused-memory__submit_task` 474, `mcp__plan-tools__report_missing_plan_file` 290, `mcp__fused-memory__get_task` 208, `mcp__fused-memory__search_tasks` 170, `mcp__escalation__escalate_blocker` 71, `mcp__escalation__escalate_info` 63, `mcp__escalation__get_task_escalations` 34, `mcp__fused-memory__get_statuses` 28, `mcp__fused-memory__update_task` 28, `mcp__escalation__get_escalation` 22, `mcp__fused-memory__find_tasks_by_metadata` 20, `mcp__fused-memory__get_ticket` 14, `mcp__fused-memory__list_tickets` 14, `mcp__fused-memory__lookup_defect_ref` 5, `mcp__escalation__get_task_escalation_history` 4, `mcp__fused-memory__get_memory_by_id` 4, `mcp__escalation__amend_escalation` 2, `mcp__fused-memory__declare_defect` 2, `mcp__escalation__get_merge_queue` 1, `mcp__fused-memory__add_dependency` 1, `mcp__fused-memory__count_memories_by_metadata` 1, `mcp__fused-memory__delete_memory` 1, `mcp__fused-memory__get_cancel_children` 1, `mcp__fused-memory__get_external_statuses` 1, `mcp__fused-memory__get_memories_by_metadata` 1

fused-memory and escalation tools offered but never called: 77 of 103.

## planner (2375 sessions)

Built-ins called: `Bash` 2265, `ToolSearch` 2263, `Read` 1849, `Grep` 1145, `TaskStop` 77, `Glob` 17, `Agent` 6, `WebFetch` 6, `ListAgents` 4, `add_plan_step` 2, `Skill` 1

MCP tools called: `mcp__plan-tools__confirm_plan` 1867, `mcp__plan-tools__add_design_decision` 1469, `mcp__plan-tools__add_plan_step` 1441, `mcp__plan-tools__add_reuse_item` 1340, `mcp__fused-memory__add_memory` 1315, `mcp__plan-tools__create_plan` 1143, `mcp__fused-memory__get_task` 858, `mcp__fused-memory__search` 797, `mcp__fused-memory__submit_task` 406, `mcp__plan-tools__update_plan_metadata` 403, `mcp__plan-tools__replace_plan_step` 373, `mcp__fused-memory__search_tasks` 354, `mcp__plan-tools__record_premise_correction` 350, `mcp__plan-tools__add_prerequisite` 298, `mcp__fused-memory__get_statuses` 277, `mcp__plan-tools__supersede_design_decision` 261, `mcp__plan-tools__drop_plan_file` 146, `mcp__fused-memory__find_tasks_by_metadata` 104, `mcp__escalation__get_escalation` 97, `mcp__plan-tools__report_unactionable_task` 90, `mcp__escalation__escalate_info` 88, `mcp__escalation__get_task_escalations` 88, `mcp__plan-tools__report_task_already_done` 86, `mcp__plan-tools__report_blocking_dependency` 84, `mcp__fused-memory__update_task` 59, `mcp__escalation__get_task_escalation_history` 54, `mcp__escalation__escalate_blocker` 45, `mcp__fused-memory__get_tasks` 24, `mcp__plan-tools__mark_step_committed` 21, `mcp__plan-tools__remove_plan_step` 15, `mcp__fused-memory__get_memory_by_id` 14, `mcp__fused-memory__add_dependency` 12, `mcp__fused-memory__get_memories_by_metadata` 8, `mcp__fused-memory__get_ticket` 7, `mcp__fused-memory__get_external_statuses` 4, `mcp__fused-memory__list_tickets` 4, `mcp__fused-memory__count_memories_by_metadata` 3, `mcp__fused-memory__get_cancel_children` 3, `mcp__plan-tools__report_false_premise` 3, `mcp__escalation__get_merge_queue` 2, `mcp__escalation__get_task_runtime_state` 2, `mcp__fused-memory__commit_planning` 2, `mcp__escalation__amend_escalation` 1, `mcp__escalation__get_pending_escalations` 1, `mcp__escalation__merge_status` 1, `mcp__fused-memory__cancel_ticket` 1, `mcp__fused-memory__declare_defect` 1, `mcp__fused-memory__get_curator_state` 1, `mcp__fused-memory__get_entity` 1, `mcp__fused-memory__get_pin_queue` 1, `mcp__fused-memory__get_task_facts` 1, `mcp__fused-memory__get_wal_status` 1, `mcp__fused-memory__lookup_defect_ref` 1, `mcp__fused-memory__remove_dependency` 1, `mcp__plan-tools__declare_withdrawn` 1, `mcp__playwright__browser_close` 1, `mcp__playwright__browser_console_messages` 1, `mcp__playwright__browser_evaluate` 1, `mcp__playwright__browser_navigate` 1

fused-memory and escalation tools offered but never called: 66 of 103.

## reviewer-comprehensive (2441 sessions)

Built-ins called: `Bash` 2417, `ToolSearch` 2416, `Read` 1407, `Grep` 711, `Monitor` 203, `TaskStop` 41, `ScheduleWakeup` 1, `Skill` 1, `WebFetch` 1, `WebSearch` 1

MCP tools called: `mcp__verdict-tools__submit_review_verdict` 2402

fused-memory and escalation tools offered but never called: 0 of 0.

## steward (522 sessions)

Built-ins called: `Bash` 517, `ToolSearch` 516, `Edit` 35, `Read` 32, `Grep` 15, `TaskStop` 14, `Write` 1

MCP tools called: `mcp__escalation__resolve_issue` 439, `mcp__fused-memory__get_task` 117, `mcp__escalation__escalate_blocker` 100, `mcp__fused-memory__update_task` 66, `mcp__escalation__get_escalation` 47, `mcp__fused-memory__submit_task` 28, `mcp__escalation__get_task_escalations` 26, `mcp__fused-memory__search_tasks` 23, `mcp__fused-memory__get_tasks` 21, `mcp__escalation__get_pending_escalations` 14, `mcp__escalation__merge_status` 14, `mcp__escalation__get_task_escalation_history` 13, `mcp__escalation__ensure_main_fix_task` 9, `mcp__fused-memory__add_dependency` 8, `mcp__fused-memory__add_memory` 8, `mcp__fused-memory__set_task_status` 7, `mcp__escalation__get_merge_queue` 6, `mcp__fused-memory__get_ticket` 4, `mcp__escalation__get_task_runtime_state` 3, `mcp__fused-memory__find_tasks_by_metadata` 3, `mcp__fused-memory__search` 3, `mcp__escalation__escalate_info` 2, `mcp__fused-memory__lookup_defect_ref` 2, `mcp__escalation__amend_escalation` 1, `mcp__escalation__get_merge_halt_status` 1, `mcp__escalation__merge_request` 1, `mcp__fused-memory__get_statuses` 1, `mcp__fused-memory__set_task_priority_override` 1

fused-memory and escalation tools offered but never called: 76 of 104.

## debugger (338 sessions)

Built-ins called: `Bash` 334, `ToolSearch` 194, `Read` 113, `Edit` 106, `Grep` 48, `TaskStop` 7, `Write` 4

MCP tools called: `mcp__fused-memory__search` 97, `mcp__fused-memory__add_memory` 94, `mcp__escalation__escalate_info` 43, `mcp__plan-tools__report_missing_plan_file` 42, `mcp__escalation__escalate_blocker` 32, `mcp__fused-memory__search_tasks` 32, `mcp__escalation__get_task_escalations` 15, `mcp__escalation__get_pending_escalations` 10, `mcp__fused-memory__get_task` 9, `mcp__escalation__get_escalation` 8, `mcp__escalation__amend_escalation` 3, `mcp__fused-memory__submit_task` 3, `mcp__escalation__get_task_escalation_history` 2, `mcp__fused-memory__get_memory_by_id` 1, `mcp__fused-memory__get_statuses` 1, `mcp__fused-memory__update_task` 1, `mcp__plan-tools__record_step_deviation` 1

fused-memory and escalation tools offered but never called: 88 of 103.

## merge-fix (144 sessions)

Built-ins called: `Bash` 122, `ToolSearch` 105, `Read` 86, `Edit` 66, `Grep` 25, `TaskStop` 5, `Write` 1

MCP tools called: `mcp__verdict-tools__submit_merge_disposition` 104, `mcp__escalation__escalate_info` 11, `mcp__escalation__escalate_blocker` 5, `mcp__escalation__get_merge_queue` 4, `mcp__escalation__merge_status` 2, `mcp__fused-memory__get_statuses` 1, `mcp__fused-memory__search` 1

fused-memory and escalation tools offered but never called: 97 of 103.

## simple-task (107 sessions)

Built-ins called: `Bash` 93, `Grep` 62, `Read` 61, `ToolSearch` 39, `Edit` 36, `TaskStop` 1

MCP tools called: `mcp__plan-tools__add_plan_step` 88, `mcp__plan-tools__create_plan` 88, `mcp__plan-tools__mark_step_done` 87, `mcp__plan-tools__report_task_already_done` 4, `mcp__fused-memory__get_statuses` 3, `mcp__fused-memory__get_task` 3, `mcp__escalation__escalate_info` 1, `mcp__fused-memory__resolve_ticket` 1, `mcp__fused-memory__submit_task` 1, `mcp__plan-tools__mark_step_committed` 1, `mcp__plan-tools__report_ready_to_merge` 1

fused-memory and escalation tools offered but never called: 98 of 103.

## integration-reviewer (18 sessions)

Built-ins called: `Bash` 18, `ToolSearch` 18, `Read` 16, `Grep` 11, `Agent` 9, `TaskStop` 3, `SendMessage` 1

MCP tools called: `mcp__fused-memory__search` 18, `mcp__fused-memory__add_memory` 16, `mcp__fused-memory__submit_task` 15, `mcp__fused-memory__search_tasks` 11, `mcp__fused-memory__get_task` 8, `mcp__escalation__escalate_info` 6, `mcp__fused-memory__get_statuses` 3, `mcp__escalation__amend_escalation` 1, `mcp__fused-memory__cancel_ticket` 1, `mcp__fused-memory__find_tasks_by_landed_files` 1, `mcp__fused-memory__find_tasks_by_metadata` 1, `mcp__fused-memory__get_memory_by_id` 1, `mcp__fused-memory__get_tasks` 1, `mcp__fused-memory__update_task` 1

fused-memory and escalation tools offered but never called: 89 of 103.

## resettled-adjudicator (352 sessions)

Built-ins called: `StructuredOutput` 352, `Bash` 7

MCP tools called: none

fused-memory and escalation tools offered but never called: 104 of 104.

## unblock-auto (305 sessions)

Built-ins called: `StructuredOutput` 302, `Bash` 284, `Grep` 253, `Read` 207, `Glob` 83, `ToolSearch` 1

MCP tools called: `mcp__fused-memory__get_task` 147, `mcp__fused-memory__search` 7, `mcp__fused-memory__get_tasks` 2, `mcp__fused-memory__list_tickets` 1, `mcp__fused-memory__search_tasks` 1

fused-memory and escalation tools offered but never called: 64 of 69.

## escalation-watcher-auto (295 sessions)

Built-ins called: `ToolSearch` 231, `Bash` 230, `Read` 9, `Grep` 8, `Agent` 1, `Glob` 1

MCP tools called: `mcp__escalation__get_pending_escalations` 230, `mcp__escalation__resolve_issue` 171, `mcp__fused-memory__get_task` 168, `mcp__escalation__get_task_escalations` 165, `mcp__escalation__promote_to_l2` 165, `mcp__escalation__get_escalation` 39, `mcp__fused-memory__search_tasks` 23, `mcp__escalation__get_merge_queue` 18, `mcp__escalation__merge_status` 17, `mcp__fused-memory__resolve_ticket` 11, `mcp__fused-memory__get_statuses` 9, `mcp__fused-memory__add_dependency` 8, `mcp__fused-memory__find_tasks_by_metadata` 8, `mcp__fused-memory__submit_task` 8, `mcp__fused-memory__update_task` 5, `mcp__escalation__stamp_triage` 4, `mcp__fused-memory__get_ticket` 4, `mcp__escalation__get_task_escalation_history` 3, `mcp__fused-memory__get_status` 2, `mcp__escalation__get_task_runtime_state` 1, `mcp__fused-memory__get_tasks` 1

fused-memory and escalation tools offered but never called: 83 of 104.

