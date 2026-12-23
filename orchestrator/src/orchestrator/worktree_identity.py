"""Worktree identity helpers: which task a worktree holds.

Otherwise standalone (no other orchestrator imports) so both :mod:`git_ops`
and the harness can use it without re-introducing an import cycle. The one
exception is :class:`orchestrator.artifacts.TaskArtifacts`, imported narrowly
below to resolve the relocated sibling ``.task-meta`` root via the single
derivation owner ``TaskArtifacts.meta_root_for`` (W11 epsilon1) — this is
cycle-safe because ``artifacts.py`` imports only :mod:`orchestrator.config`
(a leaf with no orchestrator imports) and never imports :mod:`git_ops` or
this module, so ``worktree_identity -> artifacts -> config`` is a DAG.

A worktree's identity is the task id its lane root records:
:func:`worktree_records_another_task`.  A title is display text that
retitles change, so it never decides identity.

:func:`identities_match` and :func:`read_worktree_title` remain only for the
title-compare sites task 5493 will migrate onto
:func:`worktree_records_another_task`.
"""

from __future__ import annotations

import re
from pathlib import Path

from orchestrator.artifacts import TaskArtifacts

# Leading bracketed tag groups the orchestrator prepends to titles, e.g.
# "[auto-eval redo] Fix X" or "[redo] [hotfix] Fix X".  Stripped before
# comparison so a benign tag prefix doesn't read as an identity mismatch.
_LEADING_TAGS_RE = re.compile(r'^(?:\s*\[[^\]]*\]\s*)+')
_WS_RE = re.compile(r'\s+')


def normalize_identity(title: str | None) -> str:
    """Normalise a task title for identity comparison.

    Strips leading ``[...]`` tag groups, collapses internal whitespace, and
    casefolds.  Returns ``''`` for a blank/``None`` input.
    """
    if not title:
        return ''
    stripped = _LEADING_TAGS_RE.sub('', title)
    collapsed = _WS_RE.sub(' ', stripped).strip()
    return collapsed.casefold()


def identities_match(stored: str | None, live: str | None) -> bool:
    """Whether a worktree's stored title matches the live DB task's title.

    **Fail-open**: if either side normalises to ``''`` (a legacy/title-less
    worktree, or a task with no readable title) the function returns ``True`` —
    a missing identity cannot disprove a match, and a false-positive quarantine
    would relocate live work.  Returns ``False`` only when BOTH sides are
    present and differ.
    """
    ns = normalize_identity(stored)
    nl = normalize_identity(live)
    if not ns or not nl:
        return True
    return ns == nl


def read_worktree_title(worktree: Path) -> str | None:
    """The worktree's stored task title: its lane root, then the legacy one.

    Reads the lane ``.task-meta/<name>`` root (:meth:`TaskArtifacts.meta_root_for`),
    then the compat-window ``<worktree>/.task``; within each,
    :meth:`TaskArtifacts.read_title` prefers ``metadata.json`` over ``plan.json``.

    Returns ``None`` if no root carries a non-blank title — callers treat
    ``None`` as "unprovable", which :func:`identities_match` fails open on.
    """
    views = (
        TaskArtifacts(worktree, TaskArtifacts.meta_root_for(worktree.parent, worktree.name)),
        TaskArtifacts(worktree),
    )
    for view in views:
        title = view.read_title()
        if title is not None:
            return title
    return None


def worktree_records_another_task(worktree: Path, task_id: str) -> bool:
    """Whether *worktree*'s lane root records a task id other than *task_id*.

    A task's id is never reissued (sqlite ``id_counters``), while its title is
    display text that a premise correction, a ruling or ``update_task`` can
    change; so the title is never consulted.  A lane that records no task id
    answers ``False``: it is no evidence of another owner, and no evidence of
    *task_id*'s ownership either.
    """
    meta_root = TaskArtifacts.meta_root_for(worktree.parent, worktree.name)
    recorded = TaskArtifacts.read_lane_task_id(meta_root)
    return recorded is not None and recorded != task_id
