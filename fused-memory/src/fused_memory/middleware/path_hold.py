"""The path hold: whether a filing is born behind its project's path holder (docs/task-authoring.md §3.4).

Config ``holders.path_holds.<project_id>`` names the holder, a tracked TOML file whose ``files``
array lists repo-relative paths, and a release key. A filing naming any listed path, or a path
under a listed directory, is created depending on the holder. The rule is independent of the
follow-up hold rule, writes no record, and fails closed: a list or holder it cannot trust fails
the filing rather than letting it through unheld.
"""

from __future__ import annotations

import asyncio
import posixpath
import tomllib
from collections.abc import Collection, Iterable, Mapping
from pathlib import Path, PurePosixPath
from typing import TYPE_CHECKING, Any, ClassVar

from shared.mcp_envelope import McpErrorType
from shared.task_statuses import ACTIVE

from fused_memory.backends.task_backend_errors import (
    TASKMASTER_TOOL_ERROR,
    TaskmasterError,
    TaskNotFoundError,
)
from fused_memory.config.holders import PathHoldConfig
from fused_memory.middleware.add_task_dependencies import with_dependency_edge
from fused_memory.middleware.followup_hold import holder_marker
from fused_memory.middleware.lock_charter_guard import extract_files
from fused_memory.middleware.metadata_dict import raw_metadata_dict
from fused_memory.models.scope import resolve_project_id

if TYPE_CHECKING:
    from fused_memory.backends.task_backend_protocol import TaskBackendProtocol

__all__ = ['PathHoldUnavailableError', 'held_paths', 'matches_held_path', 'path_hold_kwargs']

_METADATA_SOURCE = 'path_hold'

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

    error_type: ClassVar[McpErrorType] = McpErrorType.PATH_HOLD_UNAVAILABLE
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
            'error_type': self.error_type.value,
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


def matches_held_path(files: Iterable[str], held: Iterable[str], *, project_root: str) -> bool:
    """True when any of *files* equals a listed path, or lies under a listed path ending in ``/``.

    Matching goes one listed path at a time and never by name prefix: ``src/engine/`` holds
    ``src/engine/core.py`` but not ``src/engine_v2/core.py`` nor a file named ``src/engine``.
    Both sides are compared as repo-relative paths (:func:`_repo_relative`), so ``./src/engine.py``
    and ``<project_root>/src/engine.py`` are held as ``src/engine.py`` is.
    """
    root = PurePosixPath(posixpath.normpath(project_root))
    listed = tuple(_repo_relative(path, root) for path in held)
    return any(
        file == path or (path.endswith('/') and file.startswith(path))
        for file in (_repo_relative(file, root) for file in files)
        for path in listed
    )


def _repo_relative(path: str, root: PurePosixPath) -> str:
    """*path* collapsed lexically, with no leading ``./``, and relative to *root* when it lies under it.

    A trailing ``/`` is kept, since it is what names a directory. No filesystem access: a symlink
    is not followed. An absolute path outside *root*, such as one in another checkout, stays
    absolute and so matches no listed path.
    """
    stripped = path.strip()
    if not stripped:
        return stripped
    collapsed = PurePosixPath(posixpath.normpath(stripped))
    if collapsed.is_absolute() and collapsed.is_relative_to(root):
        collapsed = collapsed.relative_to(root)
    text = str(collapsed)
    return f'{text}/' if stripped.endswith('/') and text not in {'.', '/'} else text


async def path_hold_kwargs(
    tm: TaskBackendProtocol,
    project_root: str,
    project_id: str,
    rule: PathHoldConfig,
    kwargs: Mapping[str, object],
    metadata: object,
    *,
    markers: Collection[str],
) -> dict[str, Any]:
    """The ``add_task`` arguments of a filing under *rule*: with the holder edge appended when it is held.

    A filing whose metadata carries a truthy ``rule.release_key``, or names no files, comes back
    unchanged before the list is read. One naming a listed path is held behind ``rule.holder``
    while that holder is active. Raises :class:`PathHoldUnavailableError`, so the filing creates
    no task, when the list cannot be read or the holder is missing or carries no registered marker
    under *markers*. The caller holds the project's write lock.
    """
    fields = raw_metadata_dict(metadata, source=_METADATA_SOURCE)
    files = extract_files(fields)
    if fields.get(rule.release_key) or not files:
        return dict(kwargs)
    listed = await asyncio.to_thread(held_paths, project_root, rule.paths_file)
    if not matches_held_path(files, listed, project_root=project_root):
        return dict(kwargs)
    try:
        holder = await tm.get_task(str(rule.holder), project_root)
    except TaskNotFoundError as exc:
        raise PathHoldUnavailableError(
            project_id=project_id, paths_file=rule.paths_file, reason=f'its holder task {rule.holder} does not exist',
        ) from exc
    if holder_marker(holder.get('metadata'), markers) is None:
        raise PathHoldUnavailableError(
            project_id=project_id, paths_file=rule.paths_file,
            reason=f'its holder task {rule.holder} carries no registered holder marker (holders.markers)',
        )
    if holder.get('status') not in ACTIVE:
        return dict(kwargs)
    return {**kwargs, 'dependencies': with_dependency_edge(kwargs.get('dependencies'), rule.holder)}
