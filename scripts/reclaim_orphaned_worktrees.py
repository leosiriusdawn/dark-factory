#!/usr/bin/env python3
"""Periodic verified reclaim of ``.worktrees-orphaned/`` parkings (task 2980).

Automates the 2026-07-23 manual reclaim of the orchestrator's quarantine base
as a recurring, safety-preserving sweep over every root in
``DASHBOARD_KNOWN_PROJECT_ROOTS`` (read through
``shared.project_layout.known_project_roots``; the main checkout alone when it
is unset). ``--repo`` narrows a run to one root. Stdout is one JSON report
object per line per root; the operator view is OPERATIONS.md
§"Orphaned-worktree reclaim (04:00)". The PRODUCER is
:meth:`orchestrator.git_ops.GitOps.quarantine_worktree`: when a worktree is
orphaned it is MOVED (``git worktree move``, so it stays a fully registered
worktree) to ``<project_root>/.worktrees-orphaned/<branch>-<ts>`` and its branch
is renamed to ``task/<branch>-<ts>``, where
``ts = datetime.now(UTC).strftime('%Y%m%dT%H%M%SZ')`` is the PARKING time. Each
parking therefore carries a preserved WIP commit on its own branch. Nothing
prunes that tree, so parkings accumulate without bound (~1.1G / 21 entries at
the 07-23 manual reclaim); this sweep is the consumer that reclaims them.

Age model
---------
Each parking's age is derived from the trailing ``-<YYYYMMDDTHHMMSSZ>`` stamp in
its DIRECTORY basename (:func:`parse_parking_dir_name`) — the parking time
stamped by ``quarantine_worktree`` — NOT the branch-creation time (which can be
days older than the parking) and NOT the directory mtime (perturbable by later
reads/writes). This is the only signal that faithfully skips freshly-parked
worktrees still referenced by in-flight triage (the 07-23 run deliberately
skipped a 1h-old parking). A basename with no valid trailing stamp is SKIPPED
with a LOUD warning — never guess an age.

A parking is reclaimed when its age STRICTLY exceeds ``--min-age-hours``
(default 48; the exact-boundary parking is KEPT). A NON-POSITIVE floor reclaims
NOTHING — the fail-safe direction is the OPPOSITE of gc_agent_transcripts
(where non-positive DISABLES the axis and keeps everything), because HERE the
age floor is the ONLY protection against reclaiming an in-flight parking, so a
mis-set ``0``/negative floor must never wipe fresh parkings.

Safety (zero content lost)
--------------------------
Per parked worktree, in order: (1) require a RESOLVABLE branch from
``git worktree list --porcelain`` (a detached / unresolvable-branch parking is
SKIPPED + logged, never removed); (2) if ``git status --porcelain`` is
non-empty, park-commit everything (``git add -A && git commit --no-verify``)
onto its branch FIRST (a ``git status`` error is treated fail-safe as
dirty->skip, mirroring ``GitOps._worktree_dirty``); (3) verify
``git rev-parse --verify refs/heads/<branch>`` resolves (content now provably
safe on a ref INDEPENDENT of the worktree); (4) ``git worktree remove --force``;
(5) ``git worktree prune`` after all removals, skipped when a registration git
marks ``prunable`` lies outside the parking root (the prune is repo-wide, so it
would drop registrations this sweep does not own). NEVER deletes branches; only ever
removes paths ``git worktree list`` reports as REGISTERED and under the parking
root (a band guard mirroring ``GitOps._refuse_foreign_band``). Non-registered
"skeleton" dirs are OUT of scope (too data-loss-risky to automate) — skipped +
logged for manual handling.

Posture: best-effort, LOUD, never-raise, exit 0 on every routine outcome
(mirrors scripts/gc_agent_transcripts.py and docs/legibility/design-invariants.md
INV-4 loud-over-silent). Every skip / removal / failure and a summary count are
logged with a stable greppable ``reclaim_orphaned_worktrees:`` prefix; a
per-worktree failure is logged + counted while its siblings are still
reclaimed. An empty or absent parking root is a no-op, and a root that is not
a verified git toplevel is refused on its own without stopping the others. A
root whose sweep raises gets an ``error`` report line and the others are still
swept; only that run exits 1 (:func:`main`).

``--predicate`` is the one exception, and the gate of the
orphaned-worktree-reclaim recurrence chain (OPERATIONS.md
§"Orphaned-worktree reclaim (04:00)"): it prints a summary line
(:class:`RunVerdict`) after the per-root reports and exits 1 when any root
failed a removal, was refused or raised. Skips stay routine there too.

Usage
-----
  # Dry-run: scan + classify + log would-reclaim, remove/commit nothing, exit 0.
  python3 scripts/reclaim_orphaned_worktrees.py --check

  # Reclaim eligible parkings under every known root's quarantine base.
  python3 scripts/reclaim_orphaned_worktrees.py

  # Narrow to one repo; override its parking root / the age floor.
  python3 scripts/reclaim_orphaned_worktrees.py --repo /path/to/repo \
      --parking-root /path/to/.worktrees-orphaned --min-age-hours 72

  # Deterministic age reference clock (tests / reproducible runs).
  python3 scripts/reclaim_orphaned_worktrees.py --now 1000000000

  # Gate mode: reclaim, then print the run summary last; exit 1 if unclean.
  python3 scripts/reclaim_orphaned_worktrees.py --predicate

This module imports only the stdlib, shared's stdlib-only layout leaf and the
stdlib-only scripts/git_env.py, by design: it does NOT import/construct
``OrchestratorConfig`` / ``GitOps`` (both config-required and side-effectful) — it re-implements the few git operations
it needs via ``subprocess``, so it runs from any checkout of this repo with
plain ``python3`` (and the wrapper needs no ``uv``/service-env, unlike the
flag-marker sweep). It reuses only the PRODUCER's naming FACTS.
"""

from __future__ import annotations

import argparse
import json
import logging
import os
import re
import subprocess
import sys
import time
from collections.abc import Mapping
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path

import _checkout as _checkout
from git_env import scrubbed_git_env
from shared.project_layout import (
    KNOWN_PROJECT_ROOTS_ENV,
    default_project_root,
    known_project_roots,
)

logger = logging.getLogger('reclaim_orphaned_worktrees')

# Stable greppable prefix on every operator-facing log line.
_LOG_PREFIX = 'reclaim_orphaned_worktrees:'

# The quarantine base is a direct sibling of the worktree dir (mirrors
# GitOps.quarantine_base: ``<worktree_dir>-orphaned``). Derived per root in
# sweep_targets() as ``<root>/.worktrees-orphaned`` unless --parking-root
# overrides it.
PARKING_ROOT_NAME = '.worktrees-orphaned'

# Default age floor. 48h sits in the task's suggested 48-72h band and clears the
# ~1h triage-reference window. A NON-POSITIVE floor reclaims NOTHING.
DEFAULT_MIN_AGE_HOURS = 48.0

# Trailing parking stamp: quarantine_worktree names each parking dir
# ``<branch>-<%Y%m%dT%H%M%SZ>``; anchor at END so a lane id embedding its own
# hyphens (``_lane-0-<ts>``) still parses off the final stamp.
_PARKING_STAMP_RE = re.compile(r'-(\d{8}T\d{6}Z)$')
_PARKING_STAMP_FORMAT = '%Y%m%dT%H%M%SZ'


def parse_parking_dir_name(name: str) -> datetime | None:
    """Parse a parking dir BASENAME's trailing stamp into a tz-aware UTC datetime.

    ``quarantine_worktree`` stamps each parking dir basename as
    ``<branch>-<%Y%m%dT%H%M%SZ>`` at the moment of parking, so the trailing
    stamp is the true "parked-at" time. The regex anchors ``-(\\d{8}T\\d{6}Z)$``
    at the END of the basename, so both ``2920-<ts>`` and ``_lane-0-<ts>`` (the
    lane id embeds its own hyphens) parse off the FINAL stamp.

    Returns a timezone-aware UTC :class:`datetime`, or ``None`` when the
    basename has no valid trailing stamp OR the stamp is calendar-invalid
    (``strptime`` ``ValueError``) — the parse is TOTAL and never raises, so an
    unparseable parking is skipped rather than crashing the sweep.
    """
    match = _PARKING_STAMP_RE.search(name)
    if match is None:
        return None
    try:
        return datetime.strptime(match.group(1), _PARKING_STAMP_FORMAT).replace(
            tzinfo=UTC
        )
    except ValueError:
        return None


@dataclass
class ParkedWorktree:
    """One registered worktree under the quarantine base (a parking).

    ``path`` is its resolved on-disk location; ``branch`` is the local branch it
    has checked out (``None`` if detached / unresolvable in
    ``git worktree list --porcelain``); ``parked_at`` is the tz-aware UTC parking
    time parsed from the dir basename's trailing stamp. Pure value object.
    """

    path: Path
    branch: str | None
    parked_at: datetime


@dataclass
class ReclaimDecision:
    """Classification of scanned parkings into keep / reclaim sets.

    ``keep`` is the list of retained :class:`ParkedWorktree` records. ``reclaim``
    pairs each eligible record with its reason (currently always ``age``). Pure
    value object — no I/O.
    """

    keep: list[ParkedWorktree] = field(default_factory=list)
    reclaim: list[tuple[ParkedWorktree, str]] = field(default_factory=list)

    @property
    def keep_paths(self) -> set[Path]:
        """Set of retained parking paths."""
        return {record.path for record in self.keep}

    @property
    def reclaim_paths(self) -> set[Path]:
        """Set of reclaimable parking paths."""
        return {record.path for record, _reason in self.reclaim}

    @property
    def reasons(self) -> dict[Path, str]:
        """Map each reclaimable parking path to its reason."""
        return {record.path: reason for record, reason in self.reclaim}


def select_reclaimable(
    records: list[ParkedWorktree],
    now: float,
    min_age_hours: float,
) -> ReclaimDecision:
    """Classify parkings into keep / reclaim by the age FLOOR (pure).

    A parking is reclaimed when its age (``now - parked_at``, both in epoch
    seconds) is STRICTLY greater than ``min_age_hours * 3600`` — a parking
    sitting exactly on the floor is KEPT (strict ``>``, not ``>=``), and one
    second older is reclaimed. The reclaim reason is always ``age``.

    A NON-POSITIVE ``min_age_hours`` reclaims NOTHING (every record kept): here
    the age floor is the ONLY protection against reclaiming an in-flight
    parking, so a mis-set ``0``/negative floor must be a safe no-op — the
    OPPOSITE of gc_agent_transcripts' "non-positive disables the axis". The
    accompanying LOUD warning is emitted by :func:`main` (the single
    argument-resolution site), keeping this classifier pure.

    Output ordering is deterministic (oldest parking first, path as tiebreak)
    regardless of input order.
    """
    ordered = sorted(records, key=lambda r: (r.parked_at.timestamp(), str(r.path)))
    if min_age_hours <= 0:
        return ReclaimDecision(keep=list(ordered), reclaim=[])

    floor_seconds = min_age_hours * 3600
    keep: list[ParkedWorktree] = []
    reclaim: list[tuple[ParkedWorktree, str]] = []
    for record in ordered:
        age_seconds = now - record.parked_at.timestamp()
        if age_seconds > floor_seconds:
            reclaim.append((record, 'age'))
        else:
            keep.append(record)
    return ReclaimDecision(keep=keep, reclaim=reclaim)


@dataclass(frozen=True)
class SweepTarget:
    """One root a sweep covers: the repository and the parking dir swept in it."""

    repo: Path
    parking_root: Path


def sweep_targets(
    repo: Path | None,
    parking_root: Path | None,
    environ: Mapping[str, str],
) -> tuple[SweepTarget, ...]:
    """The roots one run sweeps, in order.

    *repo* narrows the run to that one root, with *parking_root* honoured.
    Otherwise every root in ``DASHBOARD_KNOWN_PROJECT_ROOTS`` is swept in its
    declared order, de-duplicated; when none is set, only the main checkout is
    swept, after one WARNING. *parking_root* without *repo* raises
    ``ValueError``: several roots share no single parking dir.
    """
    if repo is not None:
        return (SweepTarget(repo, parking_root or repo / PARKING_ROOT_NAME),)
    if parking_root is not None:
        raise ValueError(
            '--parking-root narrows the sweep to one root; pass --repo with it'
        )
    roots = known_project_roots(environ)
    if not roots:
        roots = (default_project_root(),)
        logger.warning(
            '%s %s is unset or empty; sweeping only the main checkout %s',
            _LOG_PREFIX,
            KNOWN_PROJECT_ROOTS_ENV,
            roots[0],
        )
    return tuple(SweepTarget(root, root / PARKING_ROOT_NAME) for root in dict.fromkeys(roots))


def _run_git(args: list[str], cwd: Path) -> tuple[int, str, str]:
    """Run ``git <args>`` in *cwd*, returning ``(returncode, stdout, stderr)``.

    The single subprocess chokepoint used by EVERY git call in this module.
    Forces ``LC_ALL=C`` so porcelain output is locale-stable. A 120s ``timeout``
    bounds a hung git invocation (e.g. one blocking on an ``index.lock`` held by
    the concurrently-running orchestrator on the same repo). Best-effort +
    never-raise: an ``OSError`` (git binary missing, *cwd* vanished, etc.) OR a
    ``subprocess.TimeoutExpired`` (a hung call tripping the 120s bound —
    ``TimeoutExpired`` is a ``SubprocessError``, NOT an ``OSError``, so it must
    be caught explicitly) is mapped to a non-zero ``(1, '', <message>)`` rather
    than propagated. That keeps EVERY git chokepoint fail-safe — including the
    unguarded ``git worktree list`` in :func:`worktree_registrations` and the
    ``git worktree prune`` in :func:`_prune_when_confined` — so the never-raise /
    exit-0 posture holds even under routine git contention, without each
    caller needing its own ``try/except``.

    It is also where AMBIENT GIT REDIRECTION is removed
    (:func:`scrubbed_git_env`). Every call in this module targets its
    repository via ``cwd=``, and ``cwd=``/``-C`` only change DIRECTORY — an
    ambient ``GIT_DIR`` skips repository discovery entirely and redirects the
    call into whatever repository it names. The scrub belongs HERE, at the one
    chokepoint no call site can bypass, rather than at each of the seven call
    sites: the defect class is "a call site that forgets the guard", so fixing
    today's seven would leave the hole open for the eighth.
    """
    env = scrubbed_git_env(os.environ)
    try:
        proc = subprocess.run(
            ['git', *args],
            cwd=str(cwd),
            capture_output=True,
            text=True,
            env=env,
            timeout=120,
        )
    except (OSError, subprocess.TimeoutExpired) as err:
        return 1, '', str(err)
    return proc.returncode, proc.stdout, proc.stderr


def is_git_toplevel(path: Path) -> bool:
    """Whether git resolves *path* itself as the root of the repository it acts on.

    ``git rev-parse --show-toplevel`` under *path*, realpath-compared to *path*
    on BOTH sides (so a legitimately SYMLINKED checkout passes, while a
    SUBDIRECTORY — whose toplevel is the enclosing repo — does not). Any
    non-zero rc, empty output, or ``OSError`` from either ``.resolve()`` is
    ``False``: fail CLOSED, since "cannot prove the target" and "proved the
    wrong target" carry the same risk of acting on a repository the caller
    never named. Inherits never-raise from :func:`_run_git`.

    QUIET by design — it never logs. Each call site owns the single LOUD
    refusal line so the message can name the action refused.

    THIS IS NOT THE ``GIT_DIR`` DEFENCE — :func:`scrubbed_git_env` is. MEASURED
    against real git: with ``cwd=<sandbox>`` and ``GIT_DIR=<decoy>/.git``,
    ``--show-toplevel`` returns ``<sandbox>`` (rc 0) — git treats cwd as the
    work tree when ``GIT_DIR`` is set and ``GIT_WORK_TREE`` is not — while
    ``--git-common-dir`` returns ``<decoy>/.git``. So this check PASSES under
    the exact leak it appears to guard against. It is the residual backstop for
    the causes the scrub cannot remove: a redirecting git env var added by a
    future git release, a nested or symlinked checkout, a ``--repo`` pointing at
    a subdirectory. The same true-but-easily-misread property as fbfeacdd00's
    census guard. DO NOT delete the scrub believing this subsumes it.
    """
    rc, out, _err = _run_git(['rev-parse', '--show-toplevel'], cwd=path)
    if rc != 0 or not out.strip():
        return False
    try:
        return Path(out.strip()).resolve() == Path(path).resolve()
    except OSError:
        return False


def _is_under(path: Path, root: Path) -> bool:
    """Whether *path* is *root* itself or a descendant of it (band guard)."""
    try:
        return path == root or path.is_relative_to(root)
    except (OSError, ValueError):
        return False


def _resolved_or_given(path: Path) -> Path:
    """*path* resolved, or *path* itself when resolving raises ``OSError``."""
    try:
        return path.resolve()
    except OSError:
        return path


@dataclass(frozen=True)
class WorktreeRegistration:
    """One record of ``git worktree list --porcelain``.

    ``path`` is resolved; ``branch`` is the checked-out local branch (``None``
    when detached or bare); ``prunable`` is git's own verdict that
    ``git worktree prune`` would drop this registration.
    """

    path: Path
    branch: str | None
    prunable: bool


def _parse_registration(block: str) -> WorktreeRegistration | None:
    path: Path | None = None
    branch: str | None = None
    prunable = False
    for line in block.splitlines():
        if line.startswith('worktree '):
            path = Path(line[len('worktree ') :]).resolve()
        elif line.startswith('branch '):
            ref = line[len('branch ') :].strip()
            head = 'refs/heads/'
            branch = ref[len(head) :] if ref.startswith(head) else ref
        elif line == 'prunable' or line.startswith('prunable '):
            prunable = True
    if path is None:
        return None
    return WorktreeRegistration(path=path, branch=branch, prunable=prunable)


def worktree_registrations(
    repo: Path, *, failure_consequence: str
) -> list[WorktreeRegistration] | None:
    """Every registration ``git worktree list --porcelain`` reports for *repo*.

    Returns ``None`` when the listing fails, after one LOUD WARNING that ends
    with the caller's *failure_consequence* (what it does instead). Never raises.
    """
    rc, out, err = _run_git(['worktree', 'list', '--porcelain'], cwd=Path(repo))
    if rc != 0:
        logger.warning(
            '%s `git worktree list` failed in %s (rc=%s): %s — %s',
            _LOG_PREFIX,
            repo,
            rc,
            err.strip(),
            failure_consequence,
        )
        return None
    parsed = (_parse_registration(block) for block in out.split('\n\n'))
    return [registration for registration in parsed if registration is not None]


def foreign_prunable_paths(
    registrations: list[WorktreeRegistration], parking_root: Path
) -> list[Path]:
    """Paths of the *prunable* registrations NOT under *parking_root* (pure)."""
    root_resolved = _resolved_or_given(Path(parking_root))
    return [
        registration.path
        for registration in registrations
        if registration.prunable and not _is_under(registration.path, root_resolved)
    ]


def list_parked_worktrees(repo: Path, parking_root: Path) -> list[ParkedWorktree]:
    """Scan :func:`worktree_registrations` for parkings under *parking_root*.

    Keeps only registrations whose RESOLVED path is under *parking_root* (the
    band guard — nothing outside the quarantine base is ever considered), and
    derives each parking's ``parked_at`` from its dir basename via
    :func:`parse_parking_dir_name`.

    A parking whose basename lacks a valid trailing stamp is SKIPPED with a LOUD
    WARNING (never guess an age). Best-effort + never-raise: a failed
    ``git worktree list`` (or absent parking root — no worktrees under it) yields
    ``[]`` LOUDLY rather than raising.
    """
    registrations = worktree_registrations(
        Path(repo), failure_consequence='treating as no parkings'
    )
    if registrations is None:
        return []

    root_resolved = _resolved_or_given(Path(parking_root))
    records: list[ParkedWorktree] = []
    for registration in registrations:
        path = registration.path
        if not _is_under(path, root_resolved):
            continue
        parked_at = parse_parking_dir_name(path.name)
        if parked_at is None:
            logger.warning(
                '%s skipping parking with unparseable basename %s (no trailing '
                '-<YYYYMMDDTHHMMSSZ> stamp) — never guess an age',
                _LOG_PREFIX,
                path,
            )
            continue
        records.append(
            ParkedWorktree(path=path, branch=registration.branch, parked_at=parked_at)
        )
    return records


def _prune_when_confined(repo: Path, parking_root: Path) -> bool:
    """Run ``git worktree prune`` in *repo* only if it can drop nothing foreign.

    The prune is repo-wide, so it runs only when every registration git marks
    ``prunable`` lies under *parking_root*. A foreign one, or a failed listing,
    skips it with one LOUD WARNING. Returns whether the prune ran and exited 0.
    The caller owns the target-verify gate. Never raises.
    """
    registrations = worktree_registrations(
        repo,
        failure_consequence='cannot list registrations; skipping the prune, fail-closed',
    )
    if registrations is None:
        return False

    foreign = foreign_prunable_paths(registrations, parking_root)
    if foreign:
        logger.warning(
            '%s skipping the final `git worktree prune` in %s — prunable '
            'registration(s) outside %s: %s; a repo-wide prune would drop '
            'registrations this sweep does not own',
            _LOG_PREFIX,
            repo,
            parking_root,
            ', '.join(str(path) for path in foreign),
        )
        return False

    rc, _out, err = _run_git(['worktree', 'prune'], cwd=repo)
    if rc != 0:
        logger.warning(
            '%s `git worktree prune` failed in %s (rc=%s): %s',
            _LOG_PREFIX,
            repo,
            rc,
            err.strip(),
        )
        return False
    return True


def is_worktree_dirty(path: Path) -> bool:
    """Whether *path*'s working tree has uncommitted content (fail-safe DIRTY).

    ``git status --porcelain`` is non-empty => dirty. Any git failure (nonzero
    rc, or *path* is not a worktree / has vanished) is treated FAIL-SAFE as
    dirty (``True``) + LOUD warning — mirroring ``GitOps._worktree_dirty``'s
    fail-safe True, so a parking whose cleanliness cannot be PROVEN is never
    removed without a park-commit first. Never raises.
    """
    rc, out, err = _run_git(['status', '--porcelain'], cwd=path)
    if rc != 0:
        logger.warning(
            '%s `git status` failed in %s (rc=%s): %s — treating as DIRTY '
            '(fail-safe)',
            _LOG_PREFIX,
            path,
            rc,
            err.strip(),
        )
        return True
    return bool(out.strip())


def branch_ref_resolves(repo: Path, branch: str) -> bool:
    """Whether ``refs/heads/<branch>`` resolves in *repo* (content is on a ref).

    ``git rev-parse --verify --quiet refs/heads/<branch>`` — ``rc == 0`` means
    the branch exists (so the parking's content is safely reachable
    INDEPENDENTLY of the worktree). Any other rc (or git failure) => ``False``.
    Never raises.
    """
    rc, _out, _err = _run_git(
        ['rev-parse', '--verify', '--quiet', f'refs/heads/{branch}'], cwd=repo
    )
    return rc == 0


def park_commit(worktree: Path, reason: str) -> str | None:
    """Snapshot a dirty parking's content onto its branch (``git add -A`` +
    ``git commit --no-verify``).

    Returns ``None`` and does nothing when the worktree is already clean (a
    no-op). Otherwise stages everything (all tracked + untracked, non-ignored
    content) and commits it with ``--no-verify`` so a rejecting pre-commit hook
    can never strand the snapshot, returning the new HEAD sha. Any git failure
    is logged LOUDLY and returns ``None`` — never raises. ``--no-verify`` and
    ``add -A`` together make "dirty -> park-commit -> zero content lost" a
    provable property: the content is now on the branch ref, reachable
    independently of the worktree.

    SELF-GUARDED: the snapshot is only ever taken against a worktree git
    confirms as its OWN toplevel (:func:`is_git_toplevel`), refusing with
    ``None`` otherwise. ``git add -A`` stages from the WORKTREE ROOT regardless
    of cwd, so an unverified target does not merely mis-scope the snapshot — it
    commits the whole tree of whatever repository git resolved. And the very
    flag that makes the snapshot un-strandable, ``--no-verify``, is the flag
    that would bypass the pre-commit hooks if such a commit ever landed in the
    wrong repository. Guarding HERE rather than trusting the caller means a
    future caller reaching this function directly inherits the guard;
    ``None`` is deliberate reuse of the existing failure channel, since
    :func:`reclaim_worktrees` already treats a ``None`` park-commit as
    "SKIP, never removed (data-loss guard)", so a refusal cannot cascade into a
    removal.
    """
    if not is_worktree_dirty(worktree):
        return None

    if not is_git_toplevel(worktree):
        logger.warning(
            '%s REFUSING to park-commit %s — it is not the root of the worktree '
            'git resolves for it; NOT staging or committing (`git add -A` would '
            'snapshot the whole resolved tree)',
            _LOG_PREFIX,
            worktree,
        )
        return None

    rc, _out, err = _run_git(['add', '-A'], cwd=worktree)
    if rc != 0:
        logger.warning(
            '%s `git add -A` failed in %s (rc=%s): %s — NOT park-committing',
            _LOG_PREFIX,
            worktree,
            rc,
            err.strip(),
        )
        return None

    rc, _out, err = _run_git(
        ['commit', '--no-verify', '-m', f'chore: park-commit reclaim ({reason})'],
        cwd=worktree,
    )
    if rc != 0:
        logger.warning(
            '%s `git commit` failed in %s (rc=%s): %s — NOT park-committing',
            _LOG_PREFIX,
            worktree,
            rc,
            err.strip(),
        )
        return None

    rc, out, err = _run_git(['rev-parse', 'HEAD'], cwd=worktree)
    if rc != 0:
        logger.warning(
            '%s `git rev-parse HEAD` failed in %s after park-commit (rc=%s): %s',
            _LOG_PREFIX,
            worktree,
            rc,
            err.strip(),
        )
        return None

    sha = out.strip()
    logger.info(
        '%s park-committed %s (reason=%s) -> %s', _LOG_PREFIX, worktree, reason, sha
    )
    return sha


def remove_worktree(repo: Path, path: Path) -> bool:
    """Remove a registered parking via ``git worktree remove --force <path>``.

    Returns ``True`` on success, ``False`` on any failure (logged LOUDLY); never
    raises. Passes NO branch-deleting flag — ``git worktree remove`` deletes only
    the working tree + the ``.git/worktrees`` admin entry and NEVER the branch
    ref, so a parking's content (already on its branch) survives the removal.
    The only destructive verb in this module, and it only ever runs on paths
    :func:`list_parked_worktrees` vetted as registered under the parking root.
    """
    rc, _out, err = _run_git(
        ['worktree', 'remove', '--force', str(path)], cwd=repo
    )
    if rc != 0:
        logger.warning(
            '%s `git worktree remove --force %s` failed (rc=%s): %s',
            _LOG_PREFIX,
            path,
            rc,
            err.strip(),
        )
        return False
    logger.info('%s removed worktree %s (branch intact)', _LOG_PREFIX, path)
    return True


@dataclass
class ReclaimOutcome:
    """Result of a :func:`reclaim_worktrees` sweep (paths, for the JSON report).

    ``reclaimed`` — parkings whose worktree was removed (branch left intact);
    ``park_committed`` — parkings whose dirty content was committed onto the
    branch before removal (a subset relationship with ``reclaimed`` in the happy
    path); ``skipped`` — parkings NOT removed by the data-loss guard
    (detached / unresolvable branch, or an un-park-committable dirty tree);
    ``failed`` — parkings whose removal (or processing) errored; ``refused`` —
    the whole sweep declined because ``repo`` could not be verified as the root
    of the repository git resolves for it (every record then lands in
    ``skipped``). Pure value object.

    ``refused`` is DEFAULTED so every existing construction stays valid; it is
    surfaced as ``refused_target`` in the JSON report because ``skipped`` alone
    cannot distinguish "detached branch" from "refused target", and the
    0 exit code carries no signal at all (INV-4 loud-over-silent).
    """

    reclaimed: list[Path] = field(default_factory=list)
    park_committed: list[Path] = field(default_factory=list)
    skipped: list[Path] = field(default_factory=list)
    failed: list[Path] = field(default_factory=list)
    refused: bool = False


def reclaim_worktrees(
    repo: Path,
    records: list[ParkedWorktree],
    *,
    dry_run: bool,
) -> ReclaimOutcome:
    """Reclaim each parking, in the fixed data-loss-guard order (best-effort).

    Guard (0), before ANY per-record work: *repo* must be the root of the
    repository git resolves for it (:func:`is_git_toplevel`). If it is not, the
    WHOLE sweep is refused — one LOUD warning, ``refused=True``, every record
    into ``skipped``, nothing removed or committed. The gate runs regardless of
    ``dry_run`` so ``--check`` reports the same answer the real run would give.

    Per record: (1) require a RESOLVABLE branch (``branch is None`` — detached —
    or ``rev-parse`` fails => SKIP + LOUD, never removed); (2) in ``dry_run``,
    log ``would reclaim`` and stop; (3) if dirty, :func:`park_commit` onto the
    branch FIRST (a park-commit failure => SKIP, never removed) then re-verify
    the branch still resolves; (4) :func:`remove_worktree`, recording
    ``reclaimed`` on success or ``failed`` on failure. Content is never removed
    until it is provably on a branch ref INDEPENDENT of the worktree, so
    "zero content lost" holds.

    Each record is wrapped in ``try/except`` so one wedged parking is logged +
    counted (``failed``) while its siblings are still reclaimed — the sweep
    NEVER raises. Callers do the age selection upstream (:func:`select_reclaimable`);
    everything passed here is treated as eligible.
    """
    outcome = ReclaimOutcome()

    # (0) Target verify — fail CLOSED before any destructive verb is reachable.
    # A refused sweep is a MISSED nightly the next run retries; sweeping a
    # repository the caller never named is unrecoverable.
    if not is_git_toplevel(repo):
        logger.warning(
            '%s REFUSING the whole sweep — repo %s is not the root of the '
            'repository git resolves for it; skipping all %d parking(s) '
            '(nothing removed, nothing committed)',
            _LOG_PREFIX,
            repo,
            len(records),
        )
        outcome.refused = True
        outcome.skipped.extend(record.path for record in records)
        return outcome

    for record in records:
        path = record.path
        branch = record.branch
        try:
            # (1) Data-loss guard: content must be reachable on a branch ref.
            if branch is None or not branch_ref_resolves(repo, branch):
                logger.warning(
                    '%s SKIP %s — branch %r is detached/unresolvable; never '
                    'removing a parking whose content is not provably on a ref',
                    _LOG_PREFIX,
                    path,
                    branch,
                )
                outcome.skipped.append(path)
                continue

            # (2) Dry-run: classify only, mutate nothing.
            if dry_run:
                logger.info(
                    '%s would reclaim %s (branch=%s)', _LOG_PREFIX, path, branch
                )
                continue

            # (3) Dirty -> park-commit onto the branch FIRST, then re-verify.
            if is_worktree_dirty(path):
                if park_commit(path, 'reclaim') is None:
                    logger.warning(
                        '%s SKIP %s — dirty parking could not be park-committed; '
                        'NOT removing (data-loss guard)',
                        _LOG_PREFIX,
                        path,
                    )
                    outcome.skipped.append(path)
                    continue
                outcome.park_committed.append(path)
                if not branch_ref_resolves(repo, branch):
                    logger.warning(
                        '%s SKIP %s — branch %r stopped resolving after '
                        'park-commit; NOT removing (data-loss guard)',
                        _LOG_PREFIX,
                        path,
                        branch,
                    )
                    outcome.skipped.append(path)
                    continue

            # (4) Content is safe on the branch — remove the worktree.
            if remove_worktree(repo, path):
                outcome.reclaimed.append(path)
            else:
                outcome.failed.append(path)
        except Exception as err:  # never let one record abort the sweep
            logger.warning(
                '%s unexpected error reclaiming %s: %s — counting as failed',
                _LOG_PREFIX,
                path,
                err,
            )
            outcome.failed.append(path)
    return outcome


def build_parser() -> argparse.ArgumentParser:
    """Build the CLI arg parser (unit-testable in isolation).

    ``--repo`` and ``--parking-root`` default to ``None``, left for
    :func:`sweep_targets` to resolve (``--repo`` narrows the run to one root,
    whose parking dir defaults to ``<repo>/.worktrees-orphaned``);
    ``--min-age-hours`` is the age floor (non-positive => reclaim
    nothing); ``--check`` is a dry-run flag; ``--now`` overrides the age
    reference clock (epoch seconds) for deterministic runs; ``--predicate``
    adds the run summary line and its gate exit code (:func:`main`).
    """
    parser = argparse.ArgumentParser(
        prog='reclaim_orphaned_worktrees.py',
        description=(
            'Periodic verified reclaim of .worktrees-orphaned/ parkings '
            '(age-floored, safety-preserving, best-effort, LOUD).'
        ),
    )
    parser.add_argument(
        '--repo',
        default=None,
        help=(
            'Narrow the sweep to this one root (default: every '
            f'{KNOWN_PROJECT_ROOTS_ENV} root, else the main checkout).'
        ),
    )
    parser.add_argument(
        '--parking-root',
        default=None,
        help=(
            f'Quarantine base to sweep (default: <repo>/{PARKING_ROOT_NAME}); '
            'requires --repo.'
        ),
    )
    parser.add_argument(
        '--min-age-hours',
        type=float,
        default=DEFAULT_MIN_AGE_HOURS,
        help=(
            'Reclaim parkings STRICTLY older than this many hours; a '
            'NON-POSITIVE value reclaims NOTHING (fail-safe, protecting fresh '
            'parkings) (default: %(default)s).'
        ),
    )
    parser.add_argument(
        '--check',
        action='store_true',
        help=(
            'Dry-run: scan + classify + log would-reclaim lines, remove/commit '
            'nothing, exit 0.'
        ),
    )
    parser.add_argument(
        '--now',
        type=float,
        default=time.time(),
        help=(
            'Age reference clock in epoch seconds (default: the current time). '
            'Pin it for deterministic age-based reclaim in tests.'
        ),
    )
    parser.add_argument(
        '--predicate',
        action='store_true',
        help=(
            'Gate mode: after the per-root reports, print a summary JSON line '
            'last and exit 1 when any root failed a removal, was refused or '
            'raised (skips do not fail it).'
        ),
    )
    return parser


def build_report(
    repo: Path,
    parking_root: Path,
    now: float,
    check: bool,
    min_age_hours: float,
    scanned: list[ParkedWorktree],
    decision: ReclaimDecision,
    outcome: ReclaimOutcome,
    pruned: bool,
) -> dict:
    """Assemble one root's machine-readable JSON report (pure — no I/O).

    The ``repo`` key names the swept root and the ``root`` key its
    *parking_root*, a key name kept for existing consumers. ``reclaimed`` is
    the count actually removed (0 in a dry-run); ``kept`` is the
    count classified as too-young by the age floor. ``skipped`` / ``failed``
    carry the best-effort data-loss-guard skips and per-worktree failures — the
    machine-readable signal (INV-4) a cron/watchdog wrapper reads without
    alarming on the 0 exit code.

    ``refused_target`` is that same channel for the fail-closed target verify:
    true when ``repo`` could not be verified as the root of the repository git
    resolves for it, so the sweep AND the final prune were declined and every
    ELIGIBLE parking landed in ``skipped``. ELIGIBLE, not scanned: the age floor
    is applied UPSTREAM of the sweep (:func:`select_reclaimable`), so a parking
    younger than ``--min-age-hours`` is counted in ``kept`` and never reaches
    ``skipped`` even under a refusal. A watchdog's refusal predicate is
    therefore ``refused_target`` itself — ``skipped == scanned`` holds only when
    no young parking is present, which on a real nightly is the uncommon case.
    It is reported SEPARATELY because
    ``skipped`` alone cannot distinguish "detached branch" from "refused
    target", and the 0 exit code carries no signal at all. A refused
    sweep is a MISSED nightly the next run retries — never a wedged timer, and
    never a sweep of a repository the caller did not name.

    ``pruned`` says whether the final ``git worktree prune`` ran and succeeded:
    false under ``--check``, a refusal, or :func:`_prune_when_confined`'s skip.
    """
    return {
        'repo': str(repo),
        'root': str(parking_root),
        'now': now,
        'check': check,
        'min_age_hours': min_age_hours,
        'scanned': len(scanned),
        'kept': len(decision.keep),
        'reclaimed': len(outcome.reclaimed),
        'reclaimed_paths': [str(p) for p in outcome.reclaimed],
        'park_committed': len(outcome.park_committed),
        'park_committed_paths': [str(p) for p in outcome.park_committed],
        'skipped': len(outcome.skipped),
        'skipped_paths': [str(p) for p in outcome.skipped],
        'failed': len(outcome.failed),
        'failed_paths': [str(p) for p in outcome.failed],
        'refused_target': outcome.refused,
        'pruned': pruned,
    }


def build_error_report(target: SweepTarget, err: Exception) -> dict:
    """The report line for a root whose sweep raised (pure — no I/O).

    It carries only ``repo``, ``root`` (the parking dir, as in
    :func:`build_report`) and ``error``. No count is known for that root, and
    leaving the count keys out keeps a reader from taking zeros as a result.
    """
    return {
        'repo': str(target.repo),
        'root': str(target.parking_root),
        'error': f'{type(err).__name__}: {err}',
    }


@dataclass(frozen=True)
class RunVerdict:
    """The ``--predicate`` verdict over one run's reports (pure value object).

    Each ``*_roots`` tuple holds the ``repo`` of every root in that state, in
    sweep order: ``failed_roots`` counted a failed removal, ``refused_roots``
    could not be verified as a repository root, and ``error_roots`` raised (an
    error line, which carries no counts). ``reclaimed`` and ``skipped`` are
    summed over the other roots. A skip is the data-loss guard working, so it
    is reported but never makes the run unclean.
    """

    roots: int
    failed_roots: tuple[str, ...]
    refused_roots: tuple[str, ...]
    error_roots: tuple[str, ...]
    reclaimed: int
    skipped: int

    @property
    def clean(self) -> bool:
        return not (self.failed_roots or self.refused_roots or self.error_roots)

    def as_json(self) -> dict:
        return {
            'clean': self.clean,
            'roots': self.roots,
            'failed_roots': list(self.failed_roots),
            'refused_roots': list(self.refused_roots),
            'error_roots': list(self.error_roots),
            'reclaimed': self.reclaimed,
            'skipped': self.skipped,
        }


def run_verdict(reports: list[dict]) -> RunVerdict:
    """Summarise the reports :func:`build_report` and :func:`build_error_report` built."""
    swept = [report for report in reports if 'error' not in report]
    return RunVerdict(
        roots=len(reports),
        failed_roots=tuple(report['repo'] for report in swept if report['failed'] > 0),
        refused_roots=tuple(report['repo'] for report in swept if report['refused_target']),
        error_roots=tuple(report['repo'] for report in reports if 'error' in report),
        reclaimed=sum(report['reclaimed'] for report in swept),
        skipped=sum(report['skipped'] for report in swept),
    )


def sweep_root(
    target: SweepTarget, *, now: float, min_age_hours: float, check: bool
) -> dict:
    """Sweep one root: scan → classify → reclaim (or dry-run) → prune; return its report.

    ``--check`` never removes/commits. A ``git worktree prune`` runs after real
    (non-check) removals to clear any stale admin entries, through
    :func:`_prune_when_confined` so it never drops a registration outside the
    parking root — gated on ``repo`` being the VERIFIED root of the repository
    git resolves for it, reusing the verdict :func:`reclaim_worktrees` already
    recorded on ``outcome.refused`` so the report and the prune can never
    disagree about one decision.

    When that verify fails, nothing in this root is swept, committed or pruned
    and the report carries ``refused_target: true`` — the machine-readable
    channel a cron/watchdog wrapper reads, since the 0 exit code cannot
    carry it. A refused sweep is a MISSED nightly the next run retries, which is
    strictly better than a sweep of a repository the caller never named.
    """
    repo, parking_root = target.repo, target.parking_root
    scanned = list_parked_worktrees(repo, parking_root)
    decision = select_reclaimable(scanned, now, min_age_hours)
    reclaim_records = [record for record, _reason in decision.reclaim]
    outcome = reclaim_worktrees(repo, reclaim_records, dry_run=check)

    pruned = False
    if not check:
        # Conditioned on BOTH not-a-dry-run and a VERIFIED target: prune is the
        # third destructive phase, so a `--repo` that git resolves to some other
        # repository never has its admin entries rewritten.
        #
        # The verdict is REUSED from `outcome.refused`, not re-probed here.
        # `reclaim_worktrees` runs exactly this gate on this same `repo`
        # unconditionally (dry-run included) and records the answer, so a second
        # `is_git_toplevel(repo)` call would add nothing but a way for the two to
        # DISAGREE: `_run_git` never raises, mapping a 120s timeout or a
        # transient OSError to rc=1, so one probe can fail where the other
        # succeeded. That would let the report say `refused_target: false` while
        # the prune was silently skipped — or, worse, `refused_target: true`
        # while the prune actually ran — which is precisely the report/behaviour
        # ambiguity the `refused_target` channel exists to remove. One decision,
        # one source of truth.
        #
        # The OTHER two gates remain INDEPENDENT in-function probes
        # (:func:`reclaim_worktrees`, :func:`park_commit`): both are callable
        # directly — the tests already call them that way — so each must carry
        # its own guard rather than trust a caller. The prune's only caller is
        # this one (:func:`_prune_when_confined` is private), so there is no
        # third caller to protect.
        if outcome.refused:
            logger.warning(
                '%s REFUSING the final `git worktree prune` — repo %s is not '
                'the root of the repository git resolves for it',
                _LOG_PREFIX,
                repo,
            )
        else:
            pruned = _prune_when_confined(repo, parking_root)

    report = build_report(
        repo=repo,
        parking_root=parking_root,
        now=now,
        check=check,
        min_age_hours=min_age_hours,
        scanned=scanned,
        decision=decision,
        outcome=outcome,
        pruned=pruned,
    )
    logger.info(
        '%s sweep complete — repo=%s root=%s scanned=%d kept=%d reclaimed=%d '
        'park_committed=%d skipped=%d failed=%d check=%s',
        _LOG_PREFIX,
        repo,
        parking_root,
        report['scanned'],
        report['kept'],
        report['reclaimed'],
        report['park_committed'],
        report['skipped'],
        report['failed'],
        check,
    )
    return report


def main(argv: list[str] | None = None) -> int:
    """Sweep every root :func:`sweep_targets` resolves, printing one report line each.

    Each root's JSON report on stdout (one object per line, flushed as that
    root finishes, in target order) and the LOUD summaries on stderr carry the
    signal, including any skips, failures and refusals, so the process exits 0
    on a routine per-worktree hiccup or an unverifiable root.

    The non-zero exits:

    - 1 when a root's sweep raised. That root's line is
      :func:`build_error_report`'s, and every other root is still swept first.
      Such an exception is a defect in this module, not a routine skip.
    - 2, argparse's usage error, for ``--parking-root`` without ``--repo``,
      before any root is touched.
    - 1 with a traceback when no roots are listed and
      ``default_project_root`` raises ``CheckoutRootError``, before any root is
      touched.

    ``--predicate`` turns the run into the gate of the orphaned-worktree-reclaim
    recurrence chain: after the per-root lines it prints :func:`run_verdict`'s
    summary as the LAST stdout line and returns 1 when any root failed a
    removal, was refused or raised, else 0. Usage errors still exit 2.
    """
    logging.basicConfig(level=logging.INFO)
    parser = build_parser()
    args = parser.parse_args(argv)

    try:
        targets = sweep_targets(
            Path(args.repo) if args.repo is not None else None,
            Path(args.parking_root) if args.parking_root is not None else None,
            os.environ,
        )
    except ValueError as err:
        parser.error(str(err))

    if args.min_age_hours <= 0:
        logger.warning(
            '%s --min-age-hours=%s is non-positive; reclaiming NOTHING '
            '(fail-safe: the age floor is the only protection for fresh '
            'parkings)',
            _LOG_PREFIX,
            args.min_age_hours,
        )

    exit_code = 0
    reports = []
    for target in targets:
        try:
            report = sweep_root(
                target, now=args.now, min_age_hours=args.min_age_hours, check=args.check
            )
        except Exception as err:  # one root's defect must not starve the roots after it
            report = build_error_report(target, err)
            logger.warning(
                '%s UNEXPECTED ERROR sweeping repo %s: %s — reported as that '
                "root's error line; the remaining roots are still swept and the "
                'run exits 1',
                _LOG_PREFIX,
                target.repo,
                report['error'],
                exc_info=True,
            )
            exit_code = 1
        print(json.dumps(report), flush=True)
        reports.append(report)
    if args.predicate:
        verdict = run_verdict(reports)
        print(json.dumps(verdict.as_json()), flush=True)
        return 0 if verdict.clean else 1
    return exit_code


if __name__ == '__main__':
    sys.exit(main())
