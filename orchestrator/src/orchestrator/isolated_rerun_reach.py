"""Whether the isolated rerun can reach any of a project's tests, read from config.

``verify.py::confirm_isolated_rerun_verdict`` reruns pytest node ids through the
registered modules' test commands, or through the root test command when no module
is registered. A module counts as reachable when the rerun's own scoper
(``isolation_scope``) turns its test_command into a structured pytest run; with no
module registered, the root counts when it is one pytest run from the worktree root
(``is_root_pytest_run``). A project with neither gives the rerun nothing to run at
merge_gate and main_probe, so ``flake_report.py`` reports class 1 there as not
applicable (plans/flake-ledger-prd.md §5.6, task 13157).
"""

from __future__ import annotations

import functools
from collections.abc import Iterable, Mapping, Sequence
from types import MappingProxyType
from typing import TYPE_CHECKING, Final

from orchestrator import verify_plan
from orchestrator.flake_ledger import FlakeCallSite
from orchestrator.uv_run_sync_flags import peel_uv_run_sync_flags
from orchestrator.verify_cmd import ToolKind, VerifyCmd, parse_config_command

if TYPE_CHECKING:
    from orchestrator.config import OrchestratorConfig

# The call sites whose discriminator reruns pytest node ids only. verify.py checks its
# _CALL_SITE_POLICY keys against this set at import (require_pytest_rerun_call_sites).
PYTEST_RERUN_CALL_SITES: Final = frozenset({FlakeCallSite.merge_gate, FlakeCallSite.main_probe})

# A placeholder rerun target for asking the scoper about a command; it is never run.
_REACH_PROBE_NODE_ID: Final = 'tests/test_reach_probe.py::test_probe'


def require_pytest_rerun_call_sites(policy_call_sites: Iterable[FlakeCallSite], *, owner: str) -> None:
    """Raise unless *policy_call_sites* are exactly :data:`PYTEST_RERUN_CALL_SITES`.

    Every call site with an isolated-rerun policy reruns pytest node ids through the
    same modules, so this module must know each one to report its class 1 as not
    applicable where the rerun cannot reach. *owner* names the policy table.
    """
    declared = frozenset(policy_call_sites)
    if declared != PYTEST_RERUN_CALL_SITES:
        raise ValueError(
            f'{owner} has isolated-rerun policies for {sorted(map(str, declared))}, but '
            'isolated_rerun_reach.py::PYTEST_RERUN_CALL_SITES lists '
            f'{sorted(map(str, PYTEST_RERUN_CALL_SITES))}. Make the two agree, or a call '
            'site the rerun cannot reach files a false gate-blind alarm.'
        )


def isolation_scope(test_command: str, node_ids: Sequence[str]) -> VerifyCmd:
    """*test_command*'s first pytest clause narrowed to *node_ids*.

    Trailing flags and chained clauses are shed. This is the isolated rerun's one
    scoping rule (``verify.py::_isolation_scope_str`` renders it).
    """
    return verify_plan.scope_truncated_to_keyword(test_command, 'pytest', list(node_ids))


def is_root_pytest_run(test_command: str | None) -> bool:
    """True when *test_command*, uv sync flags aside, is one pytest run from the worktree root.

    That is what lets the root command stand in as the one rerun module of a
    project with none (``verify.py::_root_fallback_rerun_module``).
    """
    if not test_command:
        return False
    parsed = parse_config_command(peel_uv_run_sync_flags(test_command).core)
    return parsed.tool is ToolKind.PYTEST and parsed.raw is None and parsed.cwd_rel is None


def isolation_rerun_can_scope(test_command: str | None) -> bool:
    """True when the isolated rerun's scoper makes module *test_command* a structured pytest run.

    Mirrors ``verify.py::_node_id_test_config``, which peels the uv sync flags and
    scopes the core.
    """
    if not test_command:
        return False
    scoped = isolation_scope(peel_uv_run_sync_flags(test_command).core, (_REACH_PROBE_NODE_ID,))
    return scoped.tool is ToolKind.PYTEST and scoped.raw is None


# Pure, so cached: the scoper logs the chained clauses it drops, and the harness asks
# this on every health tick.
@functools.lru_cache(maxsize=16)
def rerun_unreachable_reason(
    root_test_command: str | None, module_test_commands: tuple[str | None, ...],
) -> str | None:
    """Why the isolated rerun has no pytest run to scope, or None when it has one.

    Registered modules take precedence and the root command is then not consulted,
    as in ``verify.py::_rerun_groups``.
    """
    if module_test_commands:
        if any(isolation_rerun_can_scope(cmd) for cmd in module_test_commands):
            return None
        return (
            f'none of the {len(module_test_commands)} registered module(s) has a '
            'test_command with a pytest clause the isolated rerun can scope'
        )
    if is_root_pytest_run(root_test_command):
        return None
    return (
        'no module is registered and the root test_command '
        f'{root_test_command!r} is not one pytest run from the worktree root'
    )


def rerun_unreachable_by_call_site(config: OrchestratorConfig) -> Mapping[str, str]:
    """Each pytest-rerun call site mapped to why its rerun cannot run, or empty when it can."""
    reason = rerun_unreachable_reason(
        config.test_command,
        tuple(mc.test_command for mc in config.module_configs_or_empty.values()),
    )
    if reason is None:
        return MappingProxyType({})
    return MappingProxyType({site.value: reason for site in sorted(PYTEST_RERUN_CALL_SITES)})
