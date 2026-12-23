"""In a full-breadth pass, a test target that its owning module's own leg already runs is dropped from the leg that reaches into it."""

from __future__ import annotations

import dataclasses
import posixpath
from collections.abc import Collection, Mapping, Sequence

from orchestrator.config import ModuleConfig
from orchestrator.verify_cmd import ToolKind, VerifyCmd, parse_config_command, render


def drop_foreign_test_targets(module_configs: Sequence[ModuleConfig]) -> list[ModuleConfig]:
    """Each config less the pytest targets another listed module owns and runs, in input order.

    The deepest listed prefix holding a target's path owns it. A foreign target
    is dropped only when the owner's own test command is a structured pytest
    command one of whose targets covers it; otherwise it is kept, so a pass may
    run a tree twice but never leaves it run by no leg. A config is returned
    unchanged (the same object) unless some, but not all, of its targets drop.
    """
    run_by_owner = {mc.prefix.rstrip('/'): collected_test_targets(mc) or () for mc in module_configs}
    return [_without_targets_run_by_their_owner(mc, run_by_owner) for mc in module_configs]


def collected_test_targets(mc: ModuleConfig) -> tuple[str, ...] | None:
    """The repo-relative targets, node ids kept, of a structured pytest test_command; None for any other command."""
    cmd = _structured_pytest(mc)
    if cmd is None:
        return None
    return tuple(_repo_target(cmd.cwd_rel, target) for target in cmd.targets)


def target_covers(outer: str, inner: str) -> bool:
    """Whether collecting the repo-relative pytest target ``outer`` collects every test ``inner`` names."""
    return inner == outer or inner.startswith(outer + '::') or ('::' not in outer and inner.startswith(outer + '/'))


def _structured_pytest(mc: ModuleConfig) -> VerifyCmd | None:
    if mc.test_command is None:
        return None
    cmd = parse_config_command(mc.test_command)
    if cmd.tool is not ToolKind.PYTEST or cmd.raw is not None:
        return None
    return cmd


def _without_targets_run_by_their_owner(mc: ModuleConfig, run_by_owner: Mapping[str, tuple[str, ...]]) -> ModuleConfig:
    cmd = _structured_pytest(mc)
    if cmd is None:
        return mc
    own = mc.prefix.rstrip('/')
    kept = tuple(
        target for target in cmd.targets
        if not _run_by_another_owner(_repo_target(cmd.cwd_rel, target), own, run_by_owner)
    )
    if not kept or len(kept) == len(cmd.targets):
        return mc
    return dataclasses.replace(mc, test_command=render(dataclasses.replace(cmd, targets=kept)))


def _run_by_another_owner(target: str, own: str, run_by_owner: Mapping[str, tuple[str, ...]]) -> bool:
    owner = _owner(target.split('::', 1)[0], run_by_owner.keys())
    if owner is None or owner == own:
        return False
    return any(target_covers(outer, target) for outer in run_by_owner[owner])


def _repo_target(cwd_rel: str | None, target: str) -> str:
    file_part, sep, node = target.partition('::')
    path = posixpath.normpath(posixpath.join(cwd_rel or '', file_part)).rstrip('/')
    return path + sep + node


def _owner(path: str, prefixes: Collection[str]) -> str | None:
    owners = [p for p in prefixes if path == p or path.startswith(p + '/')]
    return max(owners, key=len, default=None)
