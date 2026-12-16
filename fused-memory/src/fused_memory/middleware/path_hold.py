"""The path hold: whether a filing is born behind its project's path holder (docs/task-authoring.md §3.4).

Config ``holders.path_holds.<project_id>`` names the holder, a tracked TOML file whose ``files``
array lists repo-relative paths, and a release key. A filing naming any listed path, or a path
under a listed directory, is created depending on the holder. The rule is independent of the
follow-up hold rule, writes no record, and fails closed: a list or holder it cannot trust fails
the filing rather than letting it through unheld.
"""

from __future__ import annotations

import tomllib
from collections.abc import Iterable
from pathlib import Path
from typing import Any, ClassVar

from fused_memory.backends.task_backend_errors import TASKMASTER_TOOL_ERROR, TaskmasterError
from fused_memory.models.scope import resolve_project_id

__all__ = ['PathHoldUnavailableError', 'held_paths', 'matches_held_path']

_HINT = (
    'This project holds filings by path, and its path hold cannot be applied, so the filing was '
    'refused rather than created unheld. Fix the list file or the holders.path_holds config '
    '(the holder must exist and carry a registered marker), or file without metadata.files. See '
    'docs/task-authoring.md §3.4.'
)


class PathHoldUnavailableError(TaskmasterError):
    """A project's path hold cannot be applied: its list cannot be read, or its holder cannot be trusted.

    Every filing that names files in that project fails the same way while this lasts.
    """

    ERROR: ClassVar[str] = 'path_hold_unavailable'

    def __init__(self, *, project_id: str, paths_file: str, reason: str) -> None:
        self.project_id = project_id
        self.paths_file = paths_file
        self.reason = reason
        super().__init__(
            TASKMASTER_TOOL_ERROR,
            f'project {project_id} holds filings by path ({paths_file}), but its path hold cannot be '
            f'applied: {reason}. This filing failed and created no task. Every filing naming files '
            f'in this project fails the same way until the list or the holders.path_holds config is '
            f'fixed.',
        )

    def to_error_dict(self) -> dict[str, Any]:
        return {
            'success': False,
            'error': self.ERROR,
            'error_type': type(self).__name__,
            'project_id': self.project_id,
            'paths_file': self.paths_file,
            'reason': self.reason,
            'hint': _HINT,
        }


class _UnreadableList(Exception):
    pass


def held_paths(project_root: str, paths_file: str) -> tuple[str, ...]:
    """The ``files`` array of the TOML file *paths_file* under *project_root*; other keys are ignored.

    Raises :class:`PathHoldUnavailableError`, naming the file, when it is missing or unreadable,
    is not valid TOML, or its ``files`` is not a list of non-empty strings.
    """
    try:
        return _read_files_array(Path(project_root) / paths_file)
    except _UnreadableList as exc:
        raise PathHoldUnavailableError(
            project_id=resolve_project_id(project_root), paths_file=paths_file, reason=f'{paths_file} {exc}',
        ) from exc


def _read_files_array(path: Path) -> tuple[str, ...]:
    try:
        document = tomllib.loads(path.read_text(encoding='utf-8'))
    except FileNotFoundError as exc:
        raise _UnreadableList('does not exist') from exc
    except (OSError, UnicodeDecodeError) as exc:
        raise _UnreadableList(f'cannot be read: {exc}') from exc
    except tomllib.TOMLDecodeError as exc:
        raise _UnreadableList(f'is not valid TOML: {exc}') from exc
    files = document.get('files')
    if not isinstance(files, list):
        raise _UnreadableList('has no `files` array')
    if not all(isinstance(entry, str) and entry for entry in files):
        raise _UnreadableList('has a `files` entry that is not a non-empty string')
    return tuple(files)


def matches_held_path(files: Iterable[str], held: Iterable[str]) -> bool:
    """True when any of *files* equals a listed path, or lies under a listed path ending in ``/``.

    Matching goes one listed path at a time and never by name prefix: ``src/engine/`` holds
    ``src/engine/core.py`` but not ``src/engine_v2/core.py`` nor a file named ``src/engine``.
    """
    listed = tuple(held)
    return any(
        file == path or (path.endswith('/') and file.startswith(path))
        for file in files
        for path in listed
    )
