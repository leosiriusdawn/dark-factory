"""In a full-breadth pass, a test target owned by another listed module is run by that module's own leg, so drop it from the leg that reaches into it."""

from __future__ import annotations

import dataclasses
import posixpath
from collections.abc import Sequence

from orchestrator.config import ModuleConfig
from orchestrator.verify_cmd import ToolKind, parse_config_command, render


def drop_foreign_test_targets(module_configs: Sequence[ModuleConfig]) -> list[ModuleConfig]:
    """Each config with the pytest targets another listed module owns removed, in input order.

    A config is returned unchanged (the same object) unless its test_command is
    a structured pytest command with some, but not all, targets foreign.
    """
    prefixes = tuple(mc.prefix.rstrip('/') for mc in module_configs)
    return [_without_foreign_targets(mc, prefixes) for mc in module_configs]


def _without_foreign_targets(mc: ModuleConfig, prefixes: tuple[str, ...]) -> ModuleConfig:
    if mc.test_command is None:
        return mc
    cmd = parse_config_command(mc.test_command)
    if cmd.tool is not ToolKind.PYTEST or cmd.raw is not None:
        return mc
    own = mc.prefix.rstrip('/')
    kept = tuple(
        target for target in cmd.targets
        if _owner(_repo_path(cmd.cwd_rel, target), prefixes) in (None, own)
    )
    if not kept or len(kept) == len(cmd.targets):
        return mc
    return dataclasses.replace(mc, test_command=render(dataclasses.replace(cmd, targets=kept)))


def _repo_path(cwd_rel: str | None, target: str) -> str:
    file_part = target.split('::', 1)[0]
    return posixpath.normpath(posixpath.join(cwd_rel or '', file_part)).rstrip('/')


def _owner(path: str, prefixes: tuple[str, ...]) -> str | None:
    owners = [p for p in prefixes if path == p or path.startswith(p + '/')]
    return max(owners, key=len, default=None)
