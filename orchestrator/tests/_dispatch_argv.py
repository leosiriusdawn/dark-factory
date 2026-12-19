"""Render a call site's captured dispatch kwargs through the real Claude argv builder.

A role-level tool policy only binds if its call site forwards it, so tests
assert on the argv the captured ``invoke_with_cap_retry`` / ``invoke_agent``
kwargs would produce, not on the role attribute alone.
"""

from __future__ import annotations

from collections.abc import Mapping
from pathlib import Path
from typing import Any

from shared.claude_argv import build_claude_argv

# An INDEPENDENT literal of the six built-ins task 10451 denies for every
# dispatched role, deliberately not imported from roles.py: asserting an argv
# against the production constant would stay green if that constant were
# emptied (see shared/tests/test_build_claude_argv.py::_CLI_2_1_283_INIT_INVENTORY).
UNCALLED_BUILTINS = frozenset({
    'Agent', 'ListAgents', 'ReportFindings', 'ScheduleWakeup', 'Skill', 'Workflow',
})


def claude_argv(dispatch_kwargs: Mapping[str, Any]) -> list[str]:
    """The argv ``build_claude_argv`` assembles from *dispatch_kwargs*.

    Keys the builder does not take (``timeout_seconds``, ``backend``, ...) are
    ignored. Every temp file the builder creates is removed before returning.
    """
    argv, temp_files = build_claude_argv(
        model=dispatch_kwargs.get('model') or 'opus',
        max_budget_usd=dispatch_kwargs.get('max_budget_usd') or 1.0,
        system_prompt=dispatch_kwargs.get('system_prompt') or '',
        max_turns=dispatch_kwargs.get('max_turns') or 1,
        permission_mode=dispatch_kwargs.get('permission_mode', 'bypassPermissions'),
        allowed_tools=dispatch_kwargs.get('allowed_tools'),
        disallowed_tools=dispatch_kwargs.get('disallowed_tools'),
        mcp_config=dispatch_kwargs.get('mcp_config'),
        output_schema=dispatch_kwargs.get('output_schema'),
        effort=dispatch_kwargs.get('effort'),
        resume_session_id=dispatch_kwargs.get('resume_session_id'),
        session_id=dispatch_kwargs.get('session_id'),
        strict_mcp_config=bool(dispatch_kwargs.get('strict_mcp_config', False)),
        setting_sources=dispatch_kwargs.get('setting_sources'),
    )
    for path in temp_files:
        Path(path).unlink(missing_ok=True)
    return argv


def flag_values(argv: list[str], flag: str) -> list[str]:
    """Every token after *flag* up to the next ``--`` flag; empty when *flag* is absent."""
    if flag not in argv:
        return []
    values = []
    for token in argv[argv.index(flag) + 1:]:
        if token.startswith('--'):
            break
        values.append(token)
    return values


def assert_uncalled_builtins_denied(argv: list[str], who: str) -> None:
    """*argv* denies all six uncalled built-ins, and Skill only together with Workflow."""
    denied = flag_values(argv, '--disallowed-tools')
    missing = sorted(UNCALLED_BUILTINS - set(denied))
    assert not missing, (
        f'{who}: --disallowed-tools lacks {missing!r}; got {denied!r}. No dispatched '
        'role calls these built-ins, so each one only adds its description to every '
        "session's prompt."
    )
    assert ('Skill' in denied) == ('Workflow' in denied), (
        f'{who}: Skill and Workflow must be denied together; got {denied!r}. With '
        "Skill denied alone, Workflow's tool description inlines a ~17,400-char "
        'reference.'
    )
