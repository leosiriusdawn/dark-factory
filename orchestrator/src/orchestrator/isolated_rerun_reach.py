"""Whether the isolated rerun can reach any of a project's tests, read from config.

``verify.py::confirm_isolated_rerun_verdict`` reruns pytest node ids through the
registered modules' test commands, or through the root test command when no module
is registered. A project with neither gives it nothing to rerun at merge_gate and
main_probe, so ``flake_report.py`` reports class 1 there as not applicable
(plans/flake-ledger-prd.md §5.6, task 13157).
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from types import MappingProxyType
from typing import TYPE_CHECKING, Final

from orchestrator.flake_ledger import FlakeCallSite
from orchestrator.uv_run_sync_flags import peel_uv_run_sync_flags
from orchestrator.verify_cmd import ToolKind, parse_config_command

if TYPE_CHECKING:
    from orchestrator.config import OrchestratorConfig

# The call sites whose discriminator reruns pytest node ids only: verify.py::_CALL_SITE_POLICY.
PYTEST_RERUN_CALL_SITES: Final = frozenset({FlakeCallSite.merge_gate, FlakeCallSite.main_probe})


def is_scopable_pytest_run(test_command: str | None, *, from_root: bool) -> bool:
    """True when *test_command*, its uv sync flags aside, is one structured pytest run.

    With *from_root*, the run must also start at the worktree root, which is what
    lets the root command stand in as the one rerun module of a project with none.
    """
    if not test_command:
        return False
    parsed = parse_config_command(peel_uv_run_sync_flags(test_command).core)
    return (
        parsed.tool is ToolKind.PYTEST
        and parsed.raw is None
        and (not from_root or parsed.cwd_rel is None)
    )


def rerun_unreachable_reason(
    root_test_command: str | None, module_test_commands: Sequence[str | None],
) -> str | None:
    """Why the isolated rerun has no pytest run to scope, or None when it has one.

    Registered modules take precedence and the root command is then not consulted,
    as in ``verify.py::_rerun_groups``.
    """
    if module_test_commands:
        if any(is_scopable_pytest_run(cmd, from_root=False) for cmd in module_test_commands):
            return None
        return (
            f'none of the {len(module_test_commands)} registered module(s) has a '
            'test_command that is a pytest run the isolated rerun can scope'
        )
    if is_scopable_pytest_run(root_test_command, from_root=True):
        return None
    return (
        'no module is registered and the root test_command '
        f'{root_test_command!r} is not one pytest run from the worktree root'
    )


def rerun_not_applicable(config: OrchestratorConfig) -> Mapping[str, str]:
    """Each pytest-rerun call site mapped to why its rerun cannot run, or empty when it can."""
    reason = rerun_unreachable_reason(
        config.test_command,
        [mc.test_command for mc in config.module_configs_or_empty.values()],
    )
    if reason is None:
        return MappingProxyType({})
    return MappingProxyType({site.value: reason for site in sorted(PYTEST_RERUN_CALL_SITES)})
