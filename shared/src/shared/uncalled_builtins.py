"""The Claude Code built-ins no dispatched session calls, denied for every spawn by invoke_agent."""

# Skill and Workflow stay together: with Skill denied alone, Workflow's description inlines
# a ~17,400-char reference. Guards: orchestrator/tests/_dispatch_argv.py::assert_uncalled_builtins_denied
# and tests/repo_guards/test_skill_workflow_deny_pairing.py.
UNCALLED_BUILTIN_TOOLS: tuple[str, ...] = (
    'Agent', 'ListAgents', 'ReportFindings', 'ScheduleWakeup', 'Skill', 'Workflow',
)
