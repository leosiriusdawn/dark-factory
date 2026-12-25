"""Builders shared by the harness-gate would-take tests: a manifest, a fake guard script and committed changes."""
from __future__ import annotations

from collections.abc import Iterable
from pathlib import Path

from orchestrator.merge_lane.harness_gate_would_take import MANIFEST_PATH


def write_manifest(root: Path, lines: Iterable[str]) -> Path:
    """Write *lines* as the harness-lane manifest under *root*, returning its path."""
    path = root / MANIFEST_PATH
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(''.join(f'{line}\n' for line in lines), encoding='utf-8')
    return path
