"""A test's project root, named for the project it stands in for.

A root's project_id is always its basename rule
(``shared/src/shared/project_id.py::project_id_for_root``), so a config for a
named project needs a root directory of that name. Imported by bare module
name (``from _named_project_root import named_project_root``).
"""

from __future__ import annotations

from pathlib import Path


def named_project_root(parent: Path, project_id: str) -> Path:
    """Create and return ``parent / project_id``, a root whose project_id is *project_id*."""
    root = parent / project_id
    root.mkdir()
    return root
