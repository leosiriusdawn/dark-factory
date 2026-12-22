"""Lock-charter directory-vs-file predicate guard (γ).

Backstop at the fused-memory task-creation path (``submit_task`` /
``commit_planning``) that REJECTS a directory string in ``metadata.files``
with a clear error, while ACCEPTING a file-level set or ``[]`` (the
deliberate defer-to-architect value).

This catches every creation path the /prd decompose guard (β) misses —
most importantly human-decompose (``submit_task(planning_mode=True)``  →
``commit_planning``), the dominant origin of over-wide directory locks
migrated verbatim from ``metadata.modules`` by commit fabfa367f5.

## Predicate contract (C-P1..C-P4, PRD §4.1)

The α/γ shared predicate is a *pure string* classification — no filesystem
stat, no model call (C-P3).  C-P3 determinism means the Python
implementation in ``shared.locking`` and reify's Bash ``_is_file_path`` in
``scripts/lock-charter-guard.sh`` (reify task 4676, status=done) are
equivalent *by construction*: same extension allowlist, same extension-less
filename allowlist, same strip/segment/ext algorithm.

## One Python home

The predicate and both vectors (``FILE_EXTENSIONS``,
``EXTENSIONLESS_FILENAMES``, ``is_file_path``, ``directory_locks``) are
``shared.locking``'s, imported and re-exported here so this module's callers
keep importing them from it.  ``shared.locking`` holds them so that
``orchestrator.scheduler`` (α) can import them without a ``fused_memory`` →
``orchestrator`` cross-package edge (no-cross-package-edge convention
documented at
``orchestrator/src/orchestrator/review_suggestions/dedup.py::sha256_16``).
Their rationale and their literal pin are there and in
``shared/tests/test_locking.py``.  Agreement with reify's
``lock-charter-guard.sh`` is checked OFF the merge gate: the nightly
``scripts/check_lock_charter_drift.py`` reports a divergence and files one
heal task for it (task 11623; ``OPERATIONS.md`` section 9a).
"""

from __future__ import annotations

from typing import Any

from shared.declared_files import declared_files
from shared.locking import EXTENSIONLESS_FILENAMES, FILE_EXTENSIONS, directory_locks, is_file_path

from fused_memory.middleware.deterministic_task_guard import DETERMINISTIC_ROUTING_HINT
from fused_memory.middleware.metadata_dict import raw_metadata_dict

__all__ = [
    'EXTENSIONLESS_FILENAMES',
    'FILE_EXTENSIONS',
    'is_file_path',
    'directory_locks',
    'extract_files',
    'lock_charter_error',
]


# ---------------------------------------------------------------------------
# List-gate helpers
# ---------------------------------------------------------------------------


def extract_files(metadata: str | dict[str, Any] | None) -> list[str]:
    """The declared files of *metadata* (dict, JSON string, or None).

    *metadata* resolves to a dict through
    :func:`fused_memory.middleware.metadata_dict.raw_metadata_dict`, so absent
    metadata is empty and unreadable metadata is empty and logged.  The files
    are :func:`shared.declared_files.declared_files` of that dict, the one
    reader of ``metadata.files``.  Accepting the metadata *value* lets the
    guard serve both the submit_task path (inline metadata arg) and the
    commit_planning path (get_task result's ``metadata`` value) without
    wrapping.
    """
    return list(declared_files(raw_metadata_dict(metadata, source='lock_charter_guard.extract_files')))


def _allowlist_lockstep(vector: str, reify_var: str, test_vector: str) -> str:
    """Name every home of the allowlist *vector*, which must all change together."""
    return (
        f'{vector} in shared/src/shared/locking.py, its one Python home, '
        f'AND to reify scripts/lock-charter-guard.sh {reify_var} (both '
        'must agree — the nightly scripts/check_lock_charter_drift.py reports '
        f'a mismatch and files the heal task), plus the {test_vector} vector '
        'in both test copies.'
    )


_DIRECTORY_HINT = (
    'Replace each directory with the specific file paths it contains, '
    'or use files=[] (the defer-to-architect value) to leave scope '
    'unspecified. Directory strings in metadata.files are rejected '
    'because they create over-wide lock charters that block unrelated '
    'work in the same directory. '
    'Note: extension matching is case-sensitive against a lowercase '
    'allowlist (e.g. "README.MD" or "config.YAML" is classified as a '
    'directory — use lowercase extensions like "README.md" instead). '
    'If the offending path has NO extension at all, "replace it with '
    'the files it contains" may be unfollowable because it IS a file '
    '(e.g. "hooks/project-checks"): an extension-less final segment '
    'counts as a file only when its exact name is listed in '
    'EXTENSIONLESS_FILENAMES. If it is a genuinely new extension-less '
    'tracked file, add its name to '
    + _allowlist_lockstep(
        'EXTENSIONLESS_FILENAMES', '_EXTLESS', '_CANONICAL_EXTENSIONLESS',
    )
)


def _has_unrecognised_extension(path: str) -> bool:
    """True iff *path* is not slash-terminated and its final segment's extension is unlisted in any case."""
    segment = path.rsplit('/', 1)[-1]
    return (
        not path.endswith('/')
        and '.' in segment
        and segment.rsplit('.', 1)[1].lower() not in FILE_EXTENSIONS
    )


def _unrecognised_extension_error(paths: list[str]) -> str:
    path_list = ', '.join(repr(p) for p in paths)
    return (
        f' {path_list} may instead be a FILE whose extension is not on the '
        'allowlist; if it is gitignored, files=[] will not help, because a '
        "task_kind='normal' task cannot deliver a gitignored file — file such "
        "work as task_kind='deterministic' (see hint)."
    )


def _unrecognised_extension_hint(paths: list[str]) -> str:
    path_list = ', '.join(repr(p) for p in paths)
    return (
        f' {path_list} may be a FILE whose extension is not on the '
        'FILE_EXTENSIONS allowlist. A gitignored file can never be committed, '
        "so a task_kind='normal' task cannot deliver it, and files=[] only "
        f'hands the same failure to the architect. {DETERMINISTIC_ROUTING_HINT} '
        'Whatever the task_kind, leave a gitignored path out of '
        'metadata.files: this check classifies it as a directory either way. '
        'If it is instead a TRACKED file, add its extension to '
        + _allowlist_lockstep('FILE_EXTENSIONS', '_EXTS', '_CANONICAL_EXTENSIONS')
    )


def lock_charter_error(
    directories: list[str],
    task_id: str | None = None,
) -> dict[str, Any]:
    """Return a structured LockCharterViolation error dict.

    Shape mirrors ``_done_gate_error`` / ``PathGuardVerdict.to_error_dict``
    so MCP callers handle it uniformly.  ``unrecognised_extension_paths``
    lists the rejected paths whose extension is unlisted in any case, i.e. may be files.

    Args:
        directories: The offending directory-like path strings.
        task_id: Optional task id to name in the error message (used by
            ``commit_planning`` to name the first offending task).
    """
    task_clause = f' (task {task_id})' if task_id else ''
    dir_list = ', '.join(repr(d) for d in directories)
    unrecognised = [d for d in directories if _has_unrecognised_extension(d)]
    error = (
        f'metadata.files contains directory declarations{task_clause}: '
        f'{dir_list}. '
        f'Declare individual file paths (e.g. "src/foo.py") or use '
        f'files=[] to defer scope to the architect.'
    )
    hint = _DIRECTORY_HINT
    if unrecognised:
        error += _unrecognised_extension_error(unrecognised)
        hint += _unrecognised_extension_hint(unrecognised)
    return {
        'error': error,
        'error_type': 'LockCharterViolation',
        'directory_paths': directories,
        'unrecognised_extension_paths': unrecognised,
        'hint': hint,
    }
