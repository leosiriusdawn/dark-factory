"""The rule the stage-1 report's per-pass files share: each lives as ``<pass directory name>.json`` in its directory
and is kept only while the observation store holds its pass."""

from __future__ import annotations

from collections.abc import Collection
from pathlib import Path


def pass_file(directory: Path, pass_name: str) -> Path:
    """The file of the pass named *pass_name* in *directory*."""
    return directory / f'{pass_name}.json'


def prune_pass_files(directory: Path, held: Collection[str]) -> None:
    """Delete each ``*.json`` file in *directory* whose stem names no pass in *held*; a missing *directory* has none."""
    if not directory.is_dir():
        return
    for path in directory.glob('*.json'):
        if path.stem not in held:
            path.unlink(missing_ok=True)
